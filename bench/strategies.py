#!/usr/bin/env python3
"""Compare routing algorithms in a virtual-time simulation.

  python3 strategies.py            all strategies, all scenarios
  python3 strategies.py validate   check the simulator against the release binary (run from backend/)

Upstream behaviour (latency, quotas, failures) is assumed, not measured. Error classes and
cooldowns copy src/route.rs. A strategy sees only status, Retry-After, latency and its own counts.

Ranking rule, fixed before the first run: success rate (ties within 0.1 point), then p95 time to
answer relative to the oracle (ties within 5%), then upstream attempts per request.
"""
import heapq, math, random, statistics as st, sys

FAIL_LATENCY = 0.43  # one live 429 through Kilo took 433 ms; live successes took 0.7 to 1.1 s


class Up:
    def __init__(self, lat, quota=None, group=None, retry_after=False, err=0.0, hang=None, shift=None, window=60.0, sigma=0.35, fail=FAIL_LATENCY):
        self.__dict__.update(lat=lat, quota=quota, group=group, retry_after=retry_after, err=err, hang=hang, shift=shift, window=window, sigma=sigma, fail=fail)


def four(**over):
    base = [dict(lat=0.9, retry_after=True), dict(lat=0.7), dict(lat=1.1, retry_after=True), dict(lat=1.5)]
    for key, values in over.items():
        for spec, value in zip(base, values):
            if value is not None:
                spec[key] = value
    return [Up(**spec) for spec in base]


def steady(rate, duration=600):
    def arrivals(rng):
        t = 0.0
        while True:
            t += rng.expovariate(rate)
            if t >= duration:
                return
            yield t
    return arrivals


def bursts(size=20, every=30, duration=600):
    def arrivals(rng):
        for start in range(0, duration, every):
            yield from sorted(start + rng.random() * 2 for _ in range(size))
    return arrivals


SCENARIOS = {
    "all healthy": (four(), steady(1.0)),
    "first choice rate-limited": (four(quota=[10]), steady(1.0)),
    "first choice hangs": (four(hang=[(100, 400)]), steady(1.0)),
    "random 5xx": (four(err=[0.2, 0.1, 0.1, 0.1]), steady(1.0)),
    "first choice slows down": (four(shift=[(200, 5.0)]), steady(1.0)),
    "small quotas, bursts": (four(quota=[15, 15, 15, 15]), bursts()),
    "shared account limit": (four(quota=[20, 20, 20, 15], group=["a", "a", "a", None]), steady(0.8)),
    "almost everything exhausted": (four(quota=[5, 5, 5, 5]), steady(1.0)),
    "first two hang": (four(hang=[(100, 400), (100, 400)]), steady(1.0)),
    "slow models (about 8 s)": ([Up(8.0, retry_after=True), Up(7.0), Up(9.0, retry_after=True), Up(12.0)], steady(1.0)),
}


class Strategy:
    """Default: priority order (what the router does today)."""
    cooldown = True
    single_probe = False
    hedge = None  # seconds before a backup request is sent
    race = False
    jitter = False
    last_resort = False  # if all are cooling, try one cooled by a 5xx (never by a 429)

    def __init__(self, n, rng):
        self.n, self.rng = n, rng
        self.busy, self.ewma, self.peak = [0] * n, [None] * n, [None] * n
        self.wins, self.tries, self.reward = [0] * n, [0] * n, [0.0] * n
        self.sent = [[] for _ in range(n)]
        self.turn = 0

    def start(self):
        """Called once per client request, before the first pick."""

    def pick(self, t, eligible):
        return eligible[0]

    def sent_to(self, t, i):
        self.busy[i] += 1
        self.sent[i].append(t)

    def result(self, t, i, status):
        """Status of a finished call, with the virtual time."""

    def done(self, i, ok, latency):
        self.busy[i] -= 1
        self.tries[i] += 1
        if ok:
            self.wins[i] += 1
            self.reward[i] += 1 / (1 + latency)
            self.ewma[i] = latency if self.ewma[i] is None else 0.8 * self.ewma[i] + 0.2 * latency
        # Peak EWMA: jump up at once on a slow sample, come down slowly.
        sample = latency if ok else max(latency, 5.0)
        old = self.peak[i]
        self.peak[i] = sample if old is None or sample > old else 0.8 * old + 0.2 * sample


class NoCooldown(Strategy):
    cooldown = False


class SingleProbe(Strategy):
    single_probe = True


class RoundRobin(Strategy):
    sticky = 1

    def start(self):
        self.base = (self.turn // self.sticky) % self.n
        self.turn += 1

    def pick(self, t, eligible):
        return min(eligible, key=lambda i: (i - self.base) % self.n)


class Sticky(RoundRobin):
    sticky = 3  # 9router's default


class WeightedRandom(Strategy):
    def pick(self, t, eligible):
        return self.rng.choices(eligible, [1 / (i + 1) for i in eligible])[0]


class Shuffle(Strategy):
    def pick(self, t, eligible):
        return self.rng.choice(eligible)


class LeastBusy(Strategy):
    def pick(self, t, eligible):
        return min(eligible, key=lambda i: (self.busy[i], i))


class LowestLatency(Strategy):
    def pick(self, t, eligible):
        return min(eligible, key=lambda i: (self.ewma[i] or 0.0, i))


class TwoChoices(Strategy):
    def pick(self, t, eligible):
        two = self.rng.sample(eligible, min(2, len(eligible)))
        return min(two, key=lambda i: (self.busy[i], i))


class PeakEwma(Strategy):
    def pick(self, t, eligible):
        return min(eligible, key=lambda i: ((self.peak[i] or 0.0) * (self.busy[i] + 1), i))


class LeastUsed(Strategy):
    def pick(self, t, eligible):
        def used(i):
            self.sent[i] = [s for s in self.sent[i] if s > t - 60]
            return len(self.sent[i])
        return min(eligible, key=lambda i: (used(i), i))


class HealthWeighted(Strategy):
    """OpenRouter-style: random, weighted towards reliable and fast."""
    def pick(self, t, eligible):
        def weight(i):
            ok = (self.wins[i] + 1) / (self.tries[i] + 1)
            return ok ** 3 / (self.ewma[i] or 1.0) ** 2
        return self.rng.choices(eligible, [weight(i) for i in eligible])[0]


class EpsilonGreedy(Strategy):
    epsilon = 0.1

    def pick(self, t, eligible):
        if self.rng.random() < self.epsilon:
            return self.rng.choice(eligible)
        return max(eligible, key=lambda i: (self.reward[i] / self.tries[i] if self.tries[i] else 1.0, -i))


class Ucb(Strategy):
    def pick(self, t, eligible):
        total = sum(self.tries) + 1
        def score(i):
            if not self.tries[i]:
                return math.inf
            return self.reward[i] / self.tries[i] + 0.3 * math.sqrt(math.log(total) / self.tries[i])
        return max(eligible, key=lambda i: (score(i), -i))


class Thompson(Strategy):
    def pick(self, t, eligible):
        def draw(i):
            ok = self.rng.betavariate(self.wins[i] + 1, self.tries[i] - self.wins[i] + 1)
            return ok / (1 + (self.ewma[i] or 0.0))
        return max(eligible, key=draw)


class Hedged(Strategy):
    hedge = 2.0


class Race(Strategy):
    race = True


class Tiers(Strategy):
    """Preferred pair first; inside a tier take the lower latency x load."""
    single_probe = True

    def pick(self, t, eligible):
        top = [i for i in eligible if i < 2] or eligible
        return min(top, key=lambda i: ((self.peak[i] or 0.0) * (self.busy[i] + 1), i))


class ProbeHedge(Strategy):
    single_probe = True
    hedge = 2.0


# Rules taken from papers. A router gets no server-side queue reports or probes, so
# C3 and Prequal run on the router's own in-flight counts and latency averages.
class C3(Strategy):
    """Suresh et al., NSDI 2015: latency times the cube of the queue estimate."""
    def pick(self, t, eligible):
        return min(eligible, key=lambda i: ((self.ewma[i] or 0.0) * (1 + self.busy[i]) ** 3, i))


class Prequal(Strategy):
    """Wydrowski et al., NSDI 2024: hot-cold rule, Q_RIF = 0.75."""
    def pick(self, t, eligible):
        limit = sorted(self.busy)[int(0.75 * (self.n - 1))]
        cold = [i for i in eligible if self.busy[i] <= limit]
        if cold:
            return min(cold, key=lambda i: (self.ewma[i] or 0.0, i))
        return min(eligible, key=lambda i: (self.busy[i], i))


class SwUcb(Strategy):
    """Garivier and Moulines: UCB over the last 100 results only."""
    def __init__(self, n, rng):
        super().__init__(n, rng)
        self.recent = []

    def done(self, i, ok, latency):
        super().done(i, ok, latency)
        self.recent = (self.recent + [(i, 1 / (1 + latency) if ok else 0.0)])[-100:]

    def pick(self, t, eligible):
        def score(i):
            got = [r for j, r in self.recent if j == i]
            if not got:
                return math.inf
            return sum(got) / len(got) + 0.3 * math.sqrt(math.log(len(self.recent)) / len(got))
        return max(eligible, key=lambda i: (score(i), -i))


class DiscountedThompson(Thompson):
    """Thompson sampling that forgets old results (factor 0.95)."""
    def done(self, i, ok, latency):
        self.wins[i] *= 0.95
        self.tries[i] *= 0.95
        super().done(i, ok, latency)


class QuotaLearner(Strategy):
    """AIMD: learn each provider's per-minute limit from its 429s, skip it when full."""
    def __init__(self, n, rng):
        super().__init__(n, rng)
        self.limit, self.good, self.now = [math.inf] * n, [[] for _ in range(n)], 0.0

    def used(self, i):
        self.good[i] = [x for x in self.good[i] if x > self.now - 60]
        return len(self.good[i])

    def pick(self, t, eligible):
        self.now = t
        room = [i for i in eligible if self.used(i) + self.busy[i] < self.limit[i]]
        return (room or eligible)[0]

    def sent_to(self, t, i):
        self.now = t
        super().sent_to(t, i)

    def result(self, t, i, status):
        self.now = t
        if status == 200:
            self.good[i].append(t)
            self.limit[i] += 0.1
        elif status == 429:
            self.limit[i] = max(1, self.used(i))


class AdaptiveThrottle(Strategy):
    """Google SRE: skip a provider with probability (requests - 2*accepts) / (requests + 1), 2 min window."""
    def __init__(self, n, rng):
        super().__init__(n, rng)
        self.log = [[] for _ in range(n)]

    def result(self, t, i, status):
        self.log[i] = [x for x in self.log[i] if x[0] > t - 120] + [(t, status == 200)]

    def pick(self, t, eligible):
        for i in eligible:
            recent = [ok for when, ok in self.log[i] if when > t - 120]
            if self.rng.random() >= max(0, (len(recent) - 2 * sum(recent)) / (len(recent) + 1)):
                return i
        return eligible[0]


class AdaptiveHedge(Strategy):
    """Dean and Barroso, "The Tail at Scale": send a backup after the observed p95 latency."""
    def __init__(self, n, rng):
        super().__init__(n, rng)
        self.seen = []

    def done(self, i, ok, latency):
        super().done(i, ok, latency)
        if ok:
            self.seen = (self.seen + [latency])[-100:]

    @property
    def hedge(self):
        return sorted(self.seen)[int(0.95 * len(self.seen))] if len(self.seen) >= 20 else 3.0


class Jitter(Strategy):
    """Priority order, backoff shortened by a random factor so retries do not line up."""
    jitter = True


# Added after seeing the first results: a fix for the cooldown flaw they exposed.
class ResortPriority(ProbeHedge):
    last_resort = True


class ResortTiers(Tiers):
    last_resort = True


class Oracle(Strategy):
    """Upper bound only: knows the future of each call. No real router can do this."""


STRATEGIES = {
    "priority fallback (today)": Strategy, "priority, no cooldown": NoCooldown, "priority + single probe": SingleProbe,
    "priority + hedge": Hedged, "priority + probe + hedge": ProbeHedge, "round-robin": RoundRobin,
    "sticky round-robin (3)": Sticky, "random": Shuffle, "weighted random": WeightedRandom, "least-busy": LeastBusy,
    "power of two choices": TwoChoices, "lowest latency": LowestLatency, "peak EWMA": PeakEwma,
    "least used last minute": LeastUsed, "health-weighted random": HealthWeighted, "epsilon-greedy": EpsilonGreedy,
    "UCB1": Ucb, "Thompson sampling": Thompson, "tiers + latency + probe": Tiers, "race all": Race,
    "C3 (adapted)": C3, "Prequal hot-cold (adapted)": Prequal, "sliding-window UCB": SwUcb,
    "discounted Thompson": DiscountedThompson, "quota learner (AIMD)": QuotaLearner,
    "SRE adaptive throttling": AdaptiveThrottle, "adaptive hedge (p95)": AdaptiveHedge,
    "priority + jittered backoff": Jitter,
    "NEW priority + probe + hedge + last resort": ResortPriority, "NEW tiers + probe + last resort": ResortTiers,
    "(reference: greedy, knows the future)": Oracle,
}


def simulate(ups, arrivals, cls, seed, timeout, trace=None, fixed=None):
    """Returns per-request (ok, seconds, attempts, provider) and per-provider attempt counts."""
    times = list(arrivals(random.Random(seed))) if trace is None else trace
    n = len(ups)
    s = cls(n, random.Random(seed * 7919 + 1))
    cool, strikes, probing, by429 = [0.0] * n, [0] * n, [False] * n, [False] * n
    windows, hits = {}, [0] * n
    out = [None] * len(times)
    state = [dict(tried=set(), live=0, attempts=0, hedged=False) for _ in times]
    events = [(t, k, "arrive", k, None) for k, t in enumerate(times)]
    heapq.heapify(events)
    serial = len(times)

    def push(t, kind, k, data=None):
        nonlocal serial
        serial += 1
        heapq.heappush(events, (t, serial, kind, k, data))

    def window(i, t):
        u = ups[i]
        key = (u.group or i, int(t // u.window))
        return key, windows.get(key, 0)

    def fate(k, i, t, peek=False):
        """(status, seconds, retry_after) the upstream would give for this call."""
        u = ups[i]
        rng = random.Random(seed * 1_000_003 + k * 101 + i)  # same draw for every strategy
        lat = u.lat * math.exp(rng.gauss(0, u.sigma))
        broken = rng.random() < u.err
        if u.shift and t >= u.shift[0]:
            lat *= u.shift[1]
        if u.hang and u.hang[0] <= t < u.hang[1]:
            return 502, timeout, None
        if fixed is not None and u.err:
            if not peek:
                fixed[i] = fixed.get(i, 0) + 1
                if fixed[i] % 4 == 1:
                    return 503, u.fail, None
            broken = False
        key, used = window(i, t)
        if u.quota is not None and used >= u.quota:
            wait = math.ceil((int(t // u.window) + 1) * u.window - t)
            return 429, u.fail, wait if u.retry_after else None
        if not peek and u.quota is not None:
            windows[key] = used + 1
        if broken:
            return 503, u.fail, None
        return (200, lat, None) if lat <= timeout else (502, timeout, None)

    def eligible(t, k):
        return [i for i in range(n) if i not in state[k]["tried"]
                and (not s.cooldown or t >= cool[i])
                and not (s.single_probe and strikes[i] and probing[i])]

    def launch(t, k):
        choices = eligible(t, k)
        if not choices and s.last_resort and not state[k]["live"]:
            choices = [i for i in range(n) if i not in state[k]["tried"] and not by429[i]]
        if not choices:
            return False
        if cls is Oracle:
            seen = {i: fate(k, i, t, peek=True) for i in choices}
            good = [i for i in choices if seen[i][0] == 200]
            if not good:
                return False
            i = min(good, key=lambda j: seen[j][1])
        else:
            i = s.pick(t, choices)
        state[k]["tried"].add(i)
        state[k]["live"] += 1
        state[k]["attempts"] += 1
        hits[i] += 1
        if strikes[i]:
            probing[i] = True
        s.sent_to(t, i)
        status, seconds, retry = fate(k, i, t)
        push(t + seconds, "reply", k, (i, status, seconds, retry))
        return True

    def finish(t, k, ok, i):
        out[k] = (ok, t - times[k], state[k]["attempts"], i)

    while events:
        t, _, kind, k, data = heapq.heappop(events)
        r = state[k]
        if kind == "arrive":
            s.start()
            if s.race:
                while launch(t, k):
                    pass
            else:
                launch(t, k)
            if not r["live"]:
                finish(t, k, False, None)
            elif s.hedge:
                push(t + s.hedge, "hedge", k)
        elif kind == "hedge":
            if out[k] is None and not r["hedged"]:
                r["hedged"] = True
                launch(t, k)
        else:
            i, status, seconds, retry = data
            r["live"] -= 1
            probing[i] = False
            s.done(i, status == 200, seconds)
            s.result(t, i, status)
            if status == 200:
                cool[i], strikes[i] = 0.0, 0
                if out[k] is None:
                    finish(t, k, True, i)
            else:
                by429[i] = status == 429
                if status == 429:
                    strikes[i] = min(strikes[i] + 1, 15)
                    secs = min(2 << (strikes[i] - 1), 300) * (s.rng.uniform(0.5, 1) if s.jitter else 1)
                else:
                    strikes[i] = max(strikes[i], 1)
                    secs = 30
                cool[i] = t + (min(retry, 1800) if retry is not None else secs)
                if out[k] is None:
                    launch(t, k)
                    if not r["live"]:
                        finish(t, k, False, None)
    return out, hits


def measure(ups, arrivals, cls, seed, timeout):
    out, _ = simulate(ups, arrivals, cls, seed, timeout)
    good = sorted(sec for ok, sec, _, _ in out if ok)
    at = lambda q: good[min(len(good) - 1, int(len(good) * q))] if good else float("nan")
    talk, switches, pairs = {}, 0, 0
    for k, (ok, _, _, i) in enumerate(out):
        if ok:
            chat = k % 10
            if chat in talk:
                pairs += 1
                switches += talk[chat] != i
            talk[chat] = i
    return dict(ok=100 * len(good) / len(out), p50=at(0.5), p95=at(0.95), p99=at(0.99),
                att=sum(a for _, _, a, _ in out) / len(out),
                pref=100 * sum(1 for ok, _, _, i in out if ok and i == 0) / max(1, len(good)),
                switch=100 * switches / max(1, pairs))


def shuffled(ups, seed):
    """Keep each position's faults and quota, give it a random position's base latency."""
    lats = [u.lat for u in ups]
    random.Random(seed * 31 + 5).shuffle(lats)
    return [Up(**{**u.__dict__, "lat": lat}) for u, lat in zip(ups, lats)]


def table(timeout, seeds):
    result = {}
    for scenario, (ups, arrivals) in SCENARIOS.items():
        for name, cls in STRATEGIES.items():
            runs = [measure(shuffled(ups, seed), arrivals, cls, seed, timeout) for seed in seeds]
            result[scenario, name] = {key: (st.median(r[key] for r in runs), st.quantiles([r[key] for r in runs], n=10))
                                      for key in runs[0]}
    return result


def order(rows):
    """rows: name -> (success, p95 ratio, attempts). Applies the fixed ranking rule with tie bands."""
    return sorted(rows, key=lambda n: (-round(rows[n][0], 1), round(math.log(rows[n][1]) / math.log(1.05)), rows[n][2]))


def tune(seeds):
    """Pick hedge delay and epsilon on seeds that are not used for the report."""
    best = {}
    for label, cls, attr, values in (("hedge", Hedged, "hedge", (1.0, 1.5, 2.0, 3.0, 5.0)), ("epsilon", EpsilonGreedy, "epsilon", (0.02, 0.05, 0.1, 0.2))):
        rows = {}
        for value in values:
            setattr(cls, attr, value)
            m = [measure(shuffled(u, seed), a, cls, seed, 20) for u, a in SCENARIOS.values() for seed in seeds]
            rows[value] = (st.mean(x["ok"] for x in m), st.geometric_mean(x["p95"] for x in m), st.mean(x["att"] for x in m))
        best[label] = order(rows)[0]
        setattr(cls, attr, best[label])
    ProbeHedge.hedge = best["hedge"]
    return best


def report():
    print("tuned on seeds 0-9:", tune(range(10)))
    seeds = range(200, 230)
    for timeout in (20, 300):
        result = table(timeout, seeds)
        print(f"\n################ first-response timeout {timeout} s, 30 seeds ################")
        overall = {}
        for scenario in SCENARIOS:
            floor = result[scenario, "(reference: greedy, knows the future)"]["p95"][0]
            rows = {n: (result[scenario, n]["ok"][0], result[scenario, n]["p95"][0] / floor, result[scenario, n]["att"][0]) for n in STRATEGIES}
            print(f"\n== {scenario} ==\n{'strategy':28}{'ok%':>7}{'(p10-p90)':>13}{'p50':>7}{'p95':>8}{'(p10-p90)':>15}{'p99':>8}{'tries':>7}{'pref%':>7}{'switch%':>8}")
            for n in order(rows):
                m = result[scenario, n]
                print(f"{n:28}{m['ok'][0]:7.1f}{m['ok'][1][0]:7.1f}-{m['ok'][1][-1]:<5.1f}{m['p50'][0]:7.2f}{m['p95'][0]:8.2f}"
                      f"{m['p95'][1][0]:8.2f}-{m['p95'][1][-1]:<6.2f}{m['p99'][0]:8.2f}{m['att'][0]:7.2f}{m['pref'][0]:7.0f}{m['switch'][0]:8.0f}")
                overall.setdefault(n, []).append(rows[n] + (m["pref"][0], m["switch"][0]))
        base = "priority fallback (today)"
        print("\nseed-by-seed against today: scenarios won / lost on p95 (>5% and >=25 of 30 seeds)")
        for n in ("priority, no cooldown", "NEW priority + probe + hedge + last resort", "NEW tiers + probe + last resort", "Thompson sampling"):
            won = lost = 0
            for scenario, (ups, arrivals) in SCENARIOS.items():
                pairs = [(measure(shuffled(ups, x), arrivals, STRATEGIES[n], x, timeout)["p95"],
                          measure(shuffled(ups, x), arrivals, STRATEGIES[base], x, timeout)["p95"]) for x in seeds]
                won += sum(a < b * 0.95 for a, b in pairs) >= 25
                lost += sum(a > b * 1.05 for a, b in pairs) >= 25
            print(f"  {n:34} won {won}  lost {lost}  of {len(SCENARIOS)}")
        total = {n: (st.mean(r[0] for r in v), st.geometric_mean(r[1] for r in v), st.mean(r[2] for r in v)) for n, v in overall.items()}
        print(f"\n== OVERALL, timeout {timeout} s ==\n{'#':>3} {'strategy':28}{'mean ok%':>9}{'worst ok%':>10}{'p95 vs oracle':>15}{'worst':>7}{'tries':>7}{'pref%':>7}{'switch%':>8}")
        for rank, n in enumerate(order(total), 1):
            v = overall[n]
            print(f"{rank:3} {n:28}{total[n][0]:9.1f}{min(r[0] for r in v):10.1f}{total[n][1]:14.2f}x{max(r[1] for r in v):7.1f}{total[n][2]:7.2f}"
                  f"{st.mean(r[3] for r in v):7.0f}{st.mean(r[4] for r in v):8.0f}")


def validate():
    """Run the router's algorithm (priority + probe + hedge + last resort) through the real release binary and the simulator with identical fixed upstreams."""
    import http.client, json, os, subprocess, tempfile, threading, time
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    cases = {
        "first always 429, no Retry-After": [Up(0.1, quota=0, window=1e9, sigma=0, fail=0.05), Up(0.2, sigma=0)],
        "first quota 5 per 10 s, Retry-After": [Up(0.1, quota=5, window=10, retry_after=True, sigma=0, fail=0.05), Up(0.2, sigma=0)],
        "both quotas 3 per 10 s, no Retry-After": [Up(0.1, quota=3, window=10, sigma=0, fail=0.05), Up(0.2, quota=3, window=10, sigma=0, fail=0.05)],
    }
    cases["first: every 4th call 503"] = [Up(0.1, err=1, sigma=0, fail=0.05), Up(0.2, sigma=0)]
    cases["first hangs 30 s, hedge after 5 s"] = [Up(30.0, sigma=0), Up(0.2, sigma=0)]
    count, gap = 90, 0.5
    for case, (label, ups) in enumerate(cases.items()):
        hits, used, zero, lock = [0, 0], {}, [None], threading.Lock()

        def server(i, u):
            class Mock(BaseHTTPRequestHandler):
                protocol_version = "HTTP/1.1"
                def do_POST(self):
                    self.rfile.read(int(self.headers["Content-Length"]))
                    with lock:
                        now = time.monotonic() - zero[0]
                        hits[i] += 1
                        key = (i, int(now // u.window))
                        limited = u.quota is not None and used.get(key, 0) >= u.quota
                        broken = not limited and u.err and hits[i] % 4 == 1
                        if not limited:
                            used[key] = used.get(key, 0) + 1
                    time.sleep(u.fail if limited or broken else u.lat)
                    body = b'{"error":{"message":"rate limit"}}' if limited else b'{"error":{"message":"down"}}' if broken else json.dumps(
                        {"id": "x", "object": "chat.completion", "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}]}).encode()
                    self.send_response(429 if limited else 503 if broken else 200)
                    if limited and u.retry_after:
                        self.send_header("Retry-After", str(math.ceil((int(now // u.window) + 1) * u.window - now)))
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                def log_message(self, *a):
                    pass
            httpd = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
            threading.Thread(target=httpd.serve_forever, daemon=True).start()
            return httpd

        mocks = [server(i, u) for i, u in enumerate(ups)]
        data = tempfile.mkdtemp()
        gw = subprocess.Popen(["./target/release/bullproxy"], env={**os.environ, "BULLPROXY_DATA": data, "PORT": "20196"},
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            time.sleep(1.5)
            admin, key = (open(f"{data}/{x}.key").read().strip() for x in ("admin", "api"))

            def post(path, body, token):
                c = http.client.HTTPConnection("127.0.0.1", 20196, timeout=30)
                c.request("POST", path, json.dumps(body), {"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
                r = c.getresponse()
                r.read()
                c.close()
                return r.status

            for i, mock in enumerate(mocks):
                assert post("/admin/providers", {"id": f"m{i}", "url": f"http://127.0.0.1:{mock.server_port}/v1/chat/completions"}, admin) == 200
                assert post("/admin/connections", {"provider": f"m{i}", "api_key": "k", "name": "k"}, admin) < 300
            assert post("/admin/combos", {"name": "chain", "models": ["m0/a", "m1/a"]}, admin) == 200
            zero[0] = time.monotonic()
            statuses = []
            for k in range(count):  # off the window edges, so clock jitter cannot move a call across one
                time.sleep(max(0, zero[0] + k * gap + 0.13 - time.monotonic()))
                statuses.append(post("/v1/chat/completions", {"model": "chain", "messages": [{"role": "user", "content": "hi"}]}, key))
        finally:
            gw.kill()
            gw.wait()
            for mock in mocks:
                mock.shutdown()
        out, sim_hits = simulate(ups, None, ResortPriority, 1, 300, trace=[k * gap + 0.13 for k in range(count)], fixed={"hedge": 5.0})
        real_ok, sim_ok = statuses.count(200), sum(ok for ok, _, _, _ in out)
        same = real_ok == sim_ok and hits == sim_hits
        print(f"{'MATCH' if same else 'DIFF '} {label:42} real: {real_ok}/{count} ok, upstream calls {hits}   sim: {sim_ok}/{count} ok, upstream calls {sim_hits}")


if __name__ == "__main__":
    validate() if "validate" in sys.argv else report()
