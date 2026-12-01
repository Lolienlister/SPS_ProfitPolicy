using SPS.Abstractions;

namespace SPS.Student;

/// <summary>
/// Adaptive profit-oriented policy for the SPS simulator.
/// It uses only SPS.Abstractions and simulation time supplied by the engine.
/// </summary>
public sealed class AdaptiveProfitPolicy : ISystemPolicy
{
    private readonly AdaptiveRpcPolicy rpcPolicy = new();

    private readonly Dictionary<string, int> cacheFrequency = new(StringComparer.Ordinal);
    private readonly Dictionary<string, TimeSpan> cacheLastAccess = new(StringComparer.Ordinal);
    private readonly Dictionary<long, TimeSpan> blockedUntil = new();
    private readonly Dictionary<long, int> endpointFailureStreak = new();
    private readonly Dictionary<long, TimeSpan> endpointLastFailure = new();

    private TimeSpan workerScaleDownSince;
    private bool workerScaleDownPending;

    public IRequestPolicy RpcPolicy => rpcPolicy;

    // No artificial processing deadline: hidden customer patience is not observable,
    // and a policy deadline could destroy otherwise profitable long-running work.
    public TimeSpan? GetProcessingBudget(RequestInfo request, Random random) => null;

    public EndpointSelectionDecision? SelectEndpoint(RoutingContext context, Random random)
    {
        var candidates = context.Endpoints
            .Where(e => e.Role == InstanceRole.Api &&
                        e.State == InstanceState.Ready &&
                        e.Mode == EndpointMode.AllowTraffic)
            .ToArray();

        if (candidates.Length == 0)
            return null; // Let the engine retry routing when an endpoint becomes available.

        var selected = candidates
            .OrderBy(e => ApiLoadScore(e, context.Now))
            .ThenBy(e => e.Id)
            .First();

        return EndpointSelectionDecision.Assign(selected.Id);
    }

    private double ApiLoadScore(EndpointInfo endpoint, TimeSpan now)
    {
        double capacity = Math.Max(1.0, endpoint.Slots * endpoint.Speed);
        double load = endpoint.OutstandingCalls / capacity;

        if (endpointLastFailure.TryGetValue(endpoint.Id, out var failedAt))
        {
            double age = Math.Max(0, (now - failedAt).TotalSeconds);
            if (age < 5)
            {
                endpointFailureStreak.TryGetValue(endpoint.Id, out int streak);
                load += Math.Min(3.0, streak * 0.45) * (1.0 - age / 5.0);
            }
        }

        return load;
    }

    public EndpointDecision ReviewEndpoint(EndpointContext context, Random random)
    {
        var endpoint = context.Endpoint;

        if (endpoint.State != InstanceState.Ready)
            return EndpointDecision.Block();

        if (blockedUntil.TryGetValue(endpoint.Id, out var until))
        {
            if (context.Now < until)
                return EndpointDecision.Block();

            blockedUntil.Remove(endpoint.Id);
            return EndpointDecision.Probe();
        }

        var latestProbe = context.RecentResults
            .Where(r => r.IsProbe)
            .OrderByDescending(r => r.Time)
            .FirstOrDefault();

        if (endpoint.Mode == EndpointMode.Probe)
        {
            if (endpoint.ProbeOutstanding)
                return EndpointDecision.Probe();

            if (latestProbe == null)
                return EndpointDecision.Probe();

            if (latestProbe.Outcome == RequestOutcome.Success)
            {
                endpointFailureStreak[endpoint.Id] = 0;
                return EndpointDecision.Allow();
            }

            blockedUntil[endpoint.Id] = context.Now + TimeSpan.FromSeconds(1.5);
            return EndpointDecision.Block();
        }

        // Three consecutive failed API calls trigger a short circuit-breaker pause.
        int consecutiveFailures = 0;
        foreach (var result in context.RecentResults.OrderByDescending(r => r.Time))
        {
            if (result.IsProbe)
                continue;

            if (context.Now - result.Time > TimeSpan.FromSeconds(5))
                break;

            if (result.Outcome == RequestOutcome.Success)
                break;

            consecutiveFailures++;
        }

        if (consecutiveFailures >= 3)
        {
            blockedUntil[endpoint.Id] = context.Now + TimeSpan.FromSeconds(1);
            return EndpointDecision.Block();
        }

        return EndpointDecision.Allow();
    }

    public CacheReadDecision OnCacheRead(CacheReadContext context, Random random)
    {
        string key = context.Request.ResourceKey;

        cacheFrequency.TryGetValue(key, out int frequency);
        cacheFrequency[key] = Math.Min(100_000, frequency + 1);
        cacheLastAccess[key] = context.Now;

        // TTL controls retention only. SourceObservedAt controls correctness/freshness.
        if (context.Entry is { } entry &&
            context.Now >= entry.SourceObservedAt &&
            context.Now - entry.SourceObservedAt <= context.Request.MaxDataAge)
        {
            return CacheReadDecision.ServeCached();
        }

        var compatibleFetch = context.PendingFetches
            .Where(f => string.Equals(f.Key, key, StringComparison.Ordinal))
            .OrderBy(f => f.StartedAt)
            .FirstOrDefault();

        if (compatibleFetch != null)
            return CacheReadDecision.JoinFetch(compatibleFetch.Id);

        return CacheReadDecision.StartFetch();
    }

    public CacheWriteDecision OnCacheFill(CacheFillContext context, Random random)
    {
        var value = context.Value;
        if (value.SizeBytes <= 0 || value.SizeBytes > context.CapacityBytes)
            return CacheWriteDecision.Skip();

        long retainedBytes = context.Entries
            .Where(e => !string.Equals(e.Key, value.Key, StringComparison.Ordinal))
            .Sum(e => e.SizeBytes);

        if (retainedBytes + value.SizeBytes <= context.CapacityBytes)
            return CacheWriteDecision.Retain(TimeSpan.FromSeconds(10));

        var evictions = new List<string>();
        var candidates = context.Entries
            .Where(e => !string.Equals(e.Key, value.Key, StringComparison.Ordinal))
            .OrderBy(e => cacheFrequency.GetValueOrDefault(e.Key, 0))
            .ThenBy(e => cacheLastAccess.GetValueOrDefault(e.Key, TimeSpan.MinValue))
            .ToArray();

        foreach (var candidate in candidates)
        {
            evictions.Add(candidate.Key);
            retainedBytes -= candidate.SizeBytes;

            if (retainedBytes + value.SizeBytes <= context.CapacityBytes)
                break;
        }

        if (retainedBytes + value.SizeBytes > context.CapacityBytes)
            return CacheWriteDecision.Skip();

        return CacheWriteDecision.Retain(TimeSpan.FromSeconds(10), evictions.ToArray());
    }

    public JobAssignmentDecision? SelectJobAssignment(JobSchedulingContext context, Random random)
    {
        if (context.QueuedJobs.Count == 0 || context.AvailableWorkers.Count == 0)
            return null;

        var job = context.QueuedJobs
            .OrderByDescending(j => JobPriority(j, context.Now))
            .ThenBy(j => j.QueuedAt)
            .ThenBy(j => j.Id)
            .First();

        var worker = context.AvailableWorkers
            .Where(w => w.Role == InstanceRole.Worker &&
                        w.State == InstanceState.Ready &&
                        w.Mode == EndpointMode.AllowTraffic &&
                        w.AssignedJobs < w.Slots)
            .OrderBy(w => (w.AssignedJobs + 0.25) / Math.Max(0.1, w.Speed))
            .ThenBy(w => w.Id)
            .FirstOrDefault();

        if (worker == null)
            return null;

        return JobAssignmentDecision.Assign(job.Id, worker.Id);
    }

    private static double JobPriority(JobInfo job, TimeSpan now)
    {
        double work = Math.Max(0.05, job.Request.EstimatedWorkSeconds);
        double revenuePerSecond = (double)job.Request.Revenue / work;
        double waiting = Math.Max(0, (now - job.QueuedAt).TotalSeconds);

        // Bounded aging prevents starvation without allowing old, low-value jobs
        // to dominate the queue indefinitely.
        double aging = 1.0 + Math.Min(2.0, waiting / 5.0) * 0.25;
        return revenuePerSecond * aging;
    }

    public JobRecoveryDecision ReviewJob(JobRecoveryContext context, Random random)
    {
        var job = context.Job;

        if (job.WorkerId == null || job.AssignedAt == null)
            return JobRecoveryDecision.KeepWaiting();

        TimeSpan lastSignal = job.LastHeartbeat ?? job.AssignedAt.Value;
        TimeSpan silence = context.Now - lastSignal;

        // Heartbeats arrive every 500 ms in the public configuration. A generous
        // threshold avoids duplicating work after a transient heartbeat/network loss.
        double expectedWork = Math.Max(0.1, job.Request.EstimatedWorkSeconds);
        double recoveryThresholdSeconds = Math.Max(2.5, expectedWork * 1.25 + 1.0);

        if (silence.TotalSeconds <= recoveryThresholdSeconds)
            return JobRecoveryDecision.KeepWaiting();

        // Requeue only after sustained silence. Old physical work may continue,
        // so recovery is deliberately conservative.
        return JobRecoveryDecision.RequeueAfter(TimeSpan.FromMilliseconds(150));
    }

    public CapacityPlan ReviewCapacity(CapacityContext context, Random random)
    {
        var settings = context.Settings;
        var activeWorkers = context.Instances
            .Where(i => i.Role == InstanceRole.Worker &&
                        i.State != InstanceState.Stopped)
            .ToArray();

        int busyAssignments = activeWorkers.Sum(w => Math.Max(0, w.AssignedJobs));
        int queued = context.QueuedJobs.Count;

        // One additional worker for each queued job, bounded by the role maximum.
        int workerTarget = Math.Clamp(
            Math.Max(2, busyAssignments + queued),
            2,
            settings.MaximumWorkers);

        int apiTarget = Math.Min(2, settings.MaximumApis);

        // Scale API only when its slots are genuinely saturated. API instances
        // compete with workers for the same compute-unit budget.
        var readyApis = context.Instances
            .Where(i => i.Role == InstanceRole.Api &&
                        i.State == InstanceState.Ready &&
                        i.Mode == EndpointMode.AllowTraffic)
            .ToArray();

        int apiSlots = readyApis.Sum(a => Math.Max(0, a.Slots));
        int apiOutstanding = readyApis.Sum(a => Math.Max(0, a.OutstandingCalls));
        bool apiSaturated = apiSlots > 0 &&
                            apiOutstanding >= Math.Max(1, (int)Math.Ceiling(apiSlots * 0.8)) &&
                            context.PendingCalls > apiSlots;

        if (apiSaturated && settings.MaximumApis >= 3 && workerTarget <= 4)
            apiTarget = 3;

        // If demand has subsided, scale down gradually rather than reacting to
        // a single empty queue. Keep at least two workers for fault tolerance.
        int currentlyAllocatedWorkers = activeWorkers.Count(i =>
            i.State is InstanceState.Ready or InstanceState.Starting);

        if (workerTarget < currentlyAllocatedWorkers)
        {
            if (!workerScaleDownPending)
            {
                workerScaleDownPending = true;
                workerScaleDownSince = context.Now;
            }

            if (context.Now - workerScaleDownSince < TimeSpan.FromSeconds(8))
                workerTarget = currentlyAllocatedWorkers;
            else
                workerScaleDownPending = false;
        }
        else
        {
            workerScaleDownPending = false;
        }

        // A 3-API plan consumes one extra compute unit. Preserve worker capacity
        // whenever queued work indicates a need for the fifth worker.
        if (apiTarget * settings.Api.ComputeUnits +
            workerTarget * settings.Worker.ComputeUnits > settings.ComputeUnitLimit)
        {
            apiTarget = Math.Min(2, settings.MaximumApis);
        }

        // Respect both compute-unit and per-role limits even for non-public settings.
        while (apiTarget * settings.Api.ComputeUnits +
               workerTarget * settings.Worker.ComputeUnits > settings.ComputeUnitLimit &&
               workerTarget > 2)
            workerTarget--;

        apiTarget = Math.Clamp(apiTarget, 0, settings.MaximumApis);
        workerTarget = Math.Clamp(workerTarget, 0, settings.MaximumWorkers);

        return new CapacityPlan(apiTarget, workerTarget);
    }

    public void Observe(SystemObservation observation)
    {
        switch (observation.Kind)
        {
            case ObservationKind.RpcAttemptCompleted when observation.EndpointId.HasValue:
                {
                    long id = observation.EndpointId.Value;
                    if (observation.Outcome == RequestOutcome.Success)
                    {
                        endpointFailureStreak[id] = 0;
                    }
                    else
                    {
                        endpointFailureStreak[id] = endpointFailureStreak.GetValueOrDefault(id) + 1;
                        endpointLastFailure[id] = observation.Now;
                    }
                    break;
                }

            case ObservationKind.ProbeCompleted when observation.EndpointId.HasValue:
                {
                    long id = observation.EndpointId.Value;
                    if (observation.Outcome == RequestOutcome.Success)
                    {
                        endpointFailureStreak[id] = 0;
                        endpointLastFailure.Remove(id);
                        blockedUntil.Remove(id);
                    }
                    else
                    {
                        blockedUntil[id] = observation.Now + TimeSpan.FromSeconds(1.5);
                        endpointLastFailure[id] = observation.Now;
                    }
                    break;
                }

            case ObservationKind.CacheEntryRemoved when observation.Key != null:
                cacheFrequency.Remove(observation.Key);
                cacheLastAccess.Remove(observation.Key);
                break;

        }
    }


    private sealed class AdaptiveRpcPolicy : IRequestPolicy
    {
        // Адаптивный тайм-аут
        private const double BaseTimeoutMs = 150.0;
        private const double MinTimeoutMs = 120.0;
        private const double MaxTimeoutMs = 600.0;
        private const double Alpha = 0.15;

        // Lucas Backoff
        private const double BaseDelayMs = 80.0;
        private const double MaxDelayMs = 2000.0;
        private const int MaxRetries = 6;

        // Jitter
        private const double JitterMin = 0.8;
        private const double JitterMax = 1.2;

        private double timeoutRate;
        private double currentTimeoutMs = BaseTimeoutMs;
        private bool initialized;

        public TimeSpan GetTimeout(RequestContext context, Random random)
        {
            // Увеличиваем тайм-аут на повторных попытках
            double attemptFactor = context.Attempt <= 1 ? 1.0 : 1.15;

            return TimeSpan.FromMilliseconds(
                currentTimeoutMs * attemptFactor
            );
        }

        public RetryDecision OnResult(
            RequestObservation observation,
            Random random)
        {
            // Обновление EWMA по частоте тайм-аутов
            double sample = observation.Outcome == RequestOutcome.Timeout
                ? 1.0
                : 0.0;

            if (!initialized)
            {
                timeoutRate = sample;
                initialized = true;
            }
            else
            {
                timeoutRate =
                    Alpha * sample +
                    (1.0 - Alpha) * timeoutRate;
            }

            // Расчёт целевого тайм-аута
            double targetTimeoutMs =
                BaseTimeoutMs * (1.0 + 2.0 * timeoutRate);

            targetTimeoutMs = Math.Clamp(
                targetTimeoutMs,
                MinTimeoutMs,
                MaxTimeoutMs
            );

            // Сглаживание изменения тайм-аута
            currentTimeoutMs =
                0.7 * currentTimeoutMs +
                0.3 * targetTimeoutMs;

            // Повторяем только временные ошибки
            if (observation.Attempt >= MaxRetries + 1)
                return RetryDecision.NoRetry();

            if (observation.Outcome != RequestOutcome.Timeout &&
                observation.Outcome != RequestOutcome.Unavailable &&
                observation.Outcome != RequestOutcome.Rejected)
            {
                return RetryDecision.NoRetry();
            }

            // Задержка по последовательности Лукаса
            double lucasNumber = GetLucas(observation.Attempt);

            // Случайный коэффициент Jitter
            double jitter =
                JitterMin +
                random.NextDouble() * (JitterMax - JitterMin);

            double delayMs = Math.Min(
                MaxDelayMs,
                BaseDelayMs * lucasNumber * jitter
            );

            return RetryDecision.RetryAfter(
                TimeSpan.FromMilliseconds(delayMs)
            );
        }

        // Числа Лукаса:
        // L0 = 2, L1 = 1, Ln = Ln-1 + Ln-2
        private static double GetLucas(int n)
        {
            if (n <= 0)
                return 2.0;

            if (n == 1)
                return 1.0;

            double previous = 2.0;
            double current = 1.0;

            for (int i = 2; i <= n; i++)
            {
                double next = previous + current;
                previous = current;
                current = next;
            }

            return current;
        }
    }

}
