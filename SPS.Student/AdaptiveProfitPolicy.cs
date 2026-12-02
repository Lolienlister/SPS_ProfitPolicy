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

    // Capacity controller state: sustained pressure is required before scaling out.
    private TimeSpan apiScaleUpSince;
    private bool apiScaleUpPending;
    private TimeSpan apiScaleDownSince;
    private bool apiScaleDownPending;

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

        var allocated = context.Instances
            .Where(i => i.State != InstanceState.Stopped)
            .ToArray();

        var activeWorkers = allocated
            .Where(i => i.Role == InstanceRole.Worker)
            .ToArray();

        var activeApis = allocated
            .Where(i => i.Role == InstanceRole.Api)
            .ToArray();

        // Worker demand follows running and queued jobs; retain two workers
        // for fault tolerance while avoiding unnecessary idle capacity.
        int busyAssignments = activeWorkers.Sum(w => Math.Max(0, w.AssignedJobs));
        int queuedJobs = context.QueuedJobs.Count;

        int workerDemand = Math.Clamp(
            Math.Max(2, busyAssignments + queuedJobs),
            2,
            settings.MaximumWorkers);

        int currentlyAllocatedWorkers = activeWorkers.Count(i =>
            i.State is InstanceState.Ready or InstanceState.Starting);

        int workerTarget = workerDemand;

        // Hysteresis for worker scale-in.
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

        // Measure API pressure only against ready endpoints that currently
        // accept traffic. PendingCalls includes API-bound logical RPCs.
        var readyApis = activeApis
            .Where(a => a.State == InstanceState.Ready &&
                        a.Mode == EndpointMode.AllowTraffic)
            .ToArray();

        int readyApiSlots = readyApis.Sum(a => Math.Max(0, a.Slots));
        int apiOutstanding = readyApis.Sum(a => Math.Max(0, a.OutstandingCalls));

        double apiUtilization = readyApiSlots == 0
            ? 0.0
            : (double)apiOutstanding / readyApiSlots;

        bool apiUnderPressure =
            readyApiSlots > 0 &&
            context.PendingCalls > readyApiSlots &&
            apiUtilization >= 0.75;

        bool apiClearlyUnderutilized =
            context.PendingCalls <= Math.Max(1, readyApiSlots / 3) &&
            apiUtilization <= 0.30;

        int currentApiCount = activeApis.Count(i =>
            i.State is InstanceState.Ready or InstanceState.Starting);

        // Scale out one API per review after sustained saturation. Repeated
        // reviews can grow the fleet progressively up to MaximumApis (6).
        if (apiUnderPressure && currentApiCount < settings.MaximumApis)
        {
            if (!apiScaleUpPending)
            {
                apiScaleUpPending = true;
                apiScaleUpSince = context.Now;
            }
        }
        else
        {
            apiScaleUpPending = false;
        }

        bool sustainedApiPressure =
            apiScaleUpPending &&
            context.Now - apiScaleUpSince >= TimeSpan.FromSeconds(1);

        // Scale in more slowly than scale out to prevent oscillation.
        if (apiClearlyUnderutilized && currentApiCount > 2)
        {
            if (!apiScaleDownPending)
            {
                apiScaleDownPending = true;
                apiScaleDownSince = context.Now;
            }
        }
        else
        {
            apiScaleDownPending = false;
        }

        int apiTarget = Math.Clamp(
            Math.Max(2, currentApiCount),
            2,
            settings.MaximumApis);

        if (sustainedApiPressure)
        {
            apiTarget = Math.Min(settings.MaximumApis, currentApiCount + 1);
            apiScaleUpPending = false;
        }
        else if (apiScaleDownPending &&
                 context.Now - apiScaleDownSince >= TimeSpan.FromSeconds(12))
        {
            apiTarget = Math.Max(2, currentApiCount - 1);
            apiScaleDownPending = false;
        }

        // Share the CU budget dynamically. In the public scenario each API
        // costs 1 CU and each Worker costs 2 CU. Worker demand is preserved
        // first; remaining CU determine the API ceiling.
        int workerCu = Math.Max(1, settings.Worker.ComputeUnits);
        int apiCu = Math.Max(1, settings.Api.ComputeUnits);

        int maxWorkersWithinBudget = settings.ComputeUnitLimit / workerCu;
        workerTarget = Math.Min(workerTarget, maxWorkersWithinBudget);

        int apiBudget = Math.Max(
            0,
            (settings.ComputeUnitLimit - workerTarget * workerCu) / apiCu);

        apiTarget = Math.Min(apiTarget, Math.Min(settings.MaximumApis, apiBudget));

        // Preserve the public scenario's baseline of at least two of each role
        // whenever the configured compute budget allows it.
        int minWorkers = Math.Min(2, settings.MaximumWorkers);
        int minApis = Math.Min(2, settings.MaximumApis);

        while (workerTarget < minWorkers &&
               (workerTarget + 1) * workerCu + apiTarget * apiCu <= settings.ComputeUnitLimit)
            workerTarget++;

        while (apiTarget < minApis &&
               workerTarget * workerCu + (apiTarget + 1) * apiCu <= settings.ComputeUnitLimit)
            apiTarget++;

        // Final guard against invalid capacity plans.
        while (apiTarget * apiCu + workerTarget * workerCu > settings.ComputeUnitLimit)
        {
            if (workerTarget > minWorkers)
                workerTarget--;
            else if (apiTarget > minApis)
                apiTarget--;
            else
                break;
        }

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
        private const double BaseTimeoutMs = 150.0;
        private const double MinTimeoutMs = 120.0;
        private const double MaxTimeoutMs = 600.0;
        private const double BaseDelayMs = 80.0;
        private const double MaxDelayMs = 2000.0;
        private const int MaxRetries = 6;
        private const double Alpha = 0.15;
        private const double Beta = 0.30;
        private const double JitterAmplitude = 0.20;

        private readonly object sync = new();

        private double timeoutRate;
        private double currentTimeoutMs = BaseTimeoutMs;
        private bool initialized;

        public TimeSpan GetTimeout(RequestContext context, Random random)
        {
            lock (sync)
                return TimeSpan.FromMilliseconds(currentTimeoutMs);
        }

        public RetryDecision OnResult(RequestObservation observation, Random random)
        {
            lock (sync)
            {
                bool timedOut = observation.Outcome == RequestOutcome.Timeout;
                UpdateTimeout(timedOut);

                if (!timedOut || observation.Attempt > MaxRetries)
                    return RetryDecision.NoRetry();

                long lucas = GetLucas(observation.Attempt);
                double jitter = 1.0 - JitterAmplitude
                    + random.NextDouble() * 2.0 * JitterAmplitude;

                double delayMs = Math.Min(
                    MaxDelayMs,
                    BaseDelayMs * lucas * jitter);

                return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(delayMs));
            }
        }

        private void UpdateTimeout(bool timedOut)
        {
            double sample = timedOut ? 1.0 : 0.0;

            if (!initialized)
            {
                timeoutRate = sample;
                initialized = true;
            }
            else
            {
                timeoutRate = Alpha * sample + (1.0 - Alpha) * timeoutRate;
            }

            double targetTimeout = BaseTimeoutMs * (1.0 + 2.0 * timeoutRate);
            targetTimeout = Math.Clamp(targetTimeout, MinTimeoutMs, MaxTimeoutMs);

            currentTimeoutMs = (1.0 - Beta) * currentTimeoutMs
                + Beta * targetTimeout;
        }

        private static long GetLucas(int index)
        {
            if (index <= 0) return 2;
            if (index == 1) return 1;

            long previous = 2;
            long current = 1;
            for (int i = 2; i <= index; i++)
            {
                if (previous > long.MaxValue - current)
                    return long.MaxValue;

                long next = previous + current;
                previous = current;
                current = next;
            }

            return current;
        }
    }
}
