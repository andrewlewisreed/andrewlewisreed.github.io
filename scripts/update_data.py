#!/usr/bin/env python3
"""Fetch public CoreScope data for the REED mesh repeaters and write data.json.

Metrics (no invented scores, no coordinates or neighbor names):
  relays_24h / relays_1h, last_heard, online (24h window)
  heard_nodes: unique 7-day reach links with we_hear > 0
  two_way: bidir reach links with max(we_hear, they_hear) >= 20
  max_link_mi: max CoreScope distance_km among those links, in miles (omitted if none)
  neighbor_degree / neighbor_rank / neighbor_ranked_of: all-time neighbour
  graph from reach importance (degree_rank among nodes_with_edges)
  observers: /health relayObserverCount (fallback: observer list length)
  avail_pct: /analytics?days=7 computedStats.availabilityPct
  snr_median / snr_top / snr_hist: neighbor avg_snr values only
  relays_spark: recent relays_24h samples accumulated in data/relays_history.json
  CoreScope ranking (from /api/nodes?role=repeater): usefulness_grade/score,
  traffic_share_score, bridge_score, coverage_score, redundancy_score,
  usefulness_rank and relay_rank among that repeater list. Other nodes'
  names and coordinates are never stored.

Only public CoreScope data is used. Coordinates, neighbor names, and locations
are never written. Stdlib only. Max 2 parallel requests with 429/503 backoff.
"""
from __future__ import annotations

import json
import os
import statistics
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

BASE = "https://corescope.wcmesh.com"
USER_AGENT = "reed-mesh-status/1.0 (+https://andrewlewisreed.github.io)"
REPEATERS = [
    ("Mr. Wayne SNA", "Wayne", "wayne", "24ddd75597090822bd4ee531bf42353a25d970291aba80d67a886e0448cb39ca"),
    ("Saigon Westminster", "Saigon", "saigon", "01d6facbe50e8a082f50f68827ab6773c2a86226fc87b57fddce21012d36a6a1"),
    ("Funky Pair", "Funky", "funky", "2823823887846a995da49684adc7c0c9f64a7708d94c706d3435311eee96a6b0"),
    ("Lake Mathews", "Lake Mathews", "lakemathews", "82df028ebc035c4ae7fc67b61afbb28bf52c2b28ba71e41ff1668c3f49adbae8"),
    ("Wardcamp", "Wardcamp", "wardcamp", "f3e203f3938f67e8415b5ae4d2f301a90b8f94970367b46158a0172fb1f28571"),
]
OC_POLYGON = (  # Orange County, CA outline (lon, lat), simplified from US Census TIGERweb county boundary
    (-118.0971, 33.7744), (-118.0923, 33.7645), (-118.092, 33.7585), (-118.1141, 33.7461),
    (-118.1478, 33.6941), (-118.1259, 33.6972), (-118.1075, 33.6688), (-118.0965, 33.6537),
    (-118.0751, 33.6396), (-118.0498, 33.62), (-118.0336, 33.6094), (-118.0153, 33.5995),
    (-118.0009, 33.5932), (-117.9738, 33.5762), (-117.934, 33.5493), (-117.8737, 33.5198),
    (-117.836, 33.5), (-117.8266, 33.497), (-117.8164, 33.4909), (-117.8148, 33.4872),
    (-117.8113, 33.482), (-117.8044, 33.4766), (-117.7933, 33.4698), (-117.7924, 33.4653),
    (-117.7905, 33.4612), (-117.7761, 33.4453), (-117.7651, 33.4315), (-117.7414, 33.4101),
    (-117.7353, 33.4074), (-117.7257, 33.4074), (-117.7136, 33.4088), (-117.6852, 33.3878),
    (-117.6662, 33.375), (-117.6538, 33.3648), (-117.6479, 33.3636), (-117.6362, 33.3491),
    (-117.6259, 33.3421), (-117.6111, 33.334), (-117.5961, 33.3859), (-117.5785, 33.4538),
    (-117.5598, 33.4514), (-117.5382, 33.4549), (-117.5095, 33.4703), (-117.5097, 33.5091),
    (-117.5038, 33.5089), (-117.5032, 33.5204), (-117.5099, 33.5205), (-117.5102, 33.534),
    (-117.4877, 33.5643), (-117.413, 33.659), (-117.458, 33.6903), (-117.4746, 33.7038),
    (-117.4971, 33.7055), (-117.534, 33.7104), (-117.5364, 33.7577), (-117.5691, 33.7646),
    (-117.5801, 33.768), (-117.5808, 33.7695), (-117.6076, 33.7977), (-117.6621, 33.8575),
    (-117.6743, 33.858), (-117.6751, 33.8687), (-117.6716, 33.8694), (-117.6793, 33.8776),
    (-117.7381, 33.9137), (-117.7831, 33.9463), (-117.852, 33.9469), (-117.872, 33.9457),
    (-117.9114, 33.9461), (-117.9196, 33.9476), (-117.9196, 33.9461), (-117.9765, 33.9461),
    (-117.9766, 33.9028), (-117.9854, 33.9028), (-117.9853, 33.8955), (-117.9941, 33.8955),
    (-117.9941, 33.8882), (-118.0029, 33.8882), (-118.0028, 33.8809), (-118.0115, 33.8808),
    (-118.0114, 33.8734), (-118.0288, 33.8733), (-118.0287, 33.866), (-118.0376, 33.866),
    (-118.0375, 33.8624), (-118.0419, 33.8623), (-118.0419, 33.8587), (-118.0462, 33.8587),
    (-118.0461, 33.8536), (-118.0504, 33.8535), (-118.0504, 33.8499), (-118.0547, 33.8498),
    (-118.0547, 33.8462), (-118.059, 33.8462), (-118.059, 33.8352), (-118.0607, 33.8346),
    (-118.0633, 33.8315), (-118.0632, 33.8197), (-118.0728, 33.8149), (-118.0847, 33.8029),
    (-118.0862, 33.7969), (-118.0966, 33.7795), (-118.0971, 33.7744),
)
# Lake Mathews is in Riverside County; it never gets an Orange County rank.
OC_EXCLUDE_SLUGS = {"lakemathews"}
OC_EXCLUDE_KEYS = {pk.lower() for _n, _s, slug, pk in REPEATERS if slug in OC_EXCLUDE_SLUGS}
MIN_PKTS = 20
OFFLINE_AFTER_H = 24
KM_TO_MI = 0.621371
SNR_BINS = (-20, -10, -5, 0, 5, 10, 20)
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
OUT = os.path.join(ROOT, "data.json")
HISTORY = os.path.join(ROOT, "data", "relays_history.json")
HISTORY_DAYS = 14
MAX_SPARK = 48  # ~24 hours of :07/:37 samples, or more if kept longer; we cap display at 48


def get_json(url, timeout=40):
    status = None
    for attempt in range(4):
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            status = exc.code
            if exc.code not in (429, 503) or attempt == 3:
                raise
        except (urllib.error.URLError, TimeoutError) as exc:
            status = str(exc)
            if attempt == 3:
                raise
        time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"HTTP {status}")


def parse_ts(s):
    if not s:
        return None
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except ValueError:
        return None


def reach_metrics(reach):
    links = (reach or {}).get("links") or []
    heard = 0
    two_way = 0
    dists = []
    for ln in links:
        try:
            we, they = float(ln.get("we_hear") or 0), float(ln.get("they_hear") or 0)
        except (TypeError, ValueError):
            we, they = 0.0, 0.0
        if we > 0:
            heard += 1
        if ln.get("bidir") and max(we, they) >= MIN_PKTS:
            two_way += 1
        dk = ln.get("distance_km")
        if dk is not None:
            try:
                dists.append(float(dk))
            except (TypeError, ValueError):
                pass
    farthest = round(max(dists) * KM_TO_MI, 1) if dists else None
    observers = (reach or {}).get("importance", {}).get("direct_observers")
    try:
        observers = int(observers) if observers is not None else None
    except (TypeError, ValueError):
        observers = None
    imp = (reach or {}).get("importance") or {}

    def as_int(v):
        try:
            return int(v) if v is not None else None
        except (TypeError, ValueError):
            return None

    return {
        "heard_nodes": heard,
        "two_way": two_way,
        "max_link_mi": farthest,
        "reach_observers": observers,
        "neighbor_degree": as_int(imp.get("neighbor_degree")),
        "neighbor_rank": as_int(imp.get("degree_rank")),
        "neighbor_ranked_of": as_int(imp.get("nodes_with_edges")),
    }


def snr_metrics(neigh):
    vals = []
    for n in (neigh or {}).get("neighbors") or []:
        v = n.get("avg_snr")
        if v is None:
            continue
        try:
            vals.append(float(v))
        except (TypeError, ValueError):
            continue
    if not vals:
        return {"snr_median": None, "snr_top": None, "snr_count": 0, "snr_hist": [0] * (len(SNR_BINS) - 1)}
    hist = [0] * (len(SNR_BINS) - 1)
    for v in vals:
        placed = False
        for i in range(len(SNR_BINS) - 1):
            if v < SNR_BINS[i + 1] or i == len(SNR_BINS) - 2:
                hist[i] += 1
                placed = True
                break
        if not placed:
            hist[-1] += 1
    return {
        "snr_median": round(statistics.median(vals), 1),
        "snr_top": round(max(vals), 1),
        "snr_count": len(vals),
        "snr_hist": hist,
    }


def health_observers(health):
    if not health:
        return None
    v = health.get("relayObserverCount")
    if v is not None:
        try:
            return int(v)
        except (TypeError, ValueError):
            pass
    obs = health.get("observers")
    if isinstance(obs, list):
        return len(obs)
    return None


def avail_pct(analytics):
    cs = (analytics or {}).get("computedStats") or {}
    v = cs.get("availabilityPct")
    if v is None:
        return None
    try:
        return round(float(v), 1)
    except (TypeError, ValueError):
        return None



def _num(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def competition_ranks(pairs):
    """Higher score is better. Competition ranking (1,2,2,4). pairs: (key, score)."""
    ordered = sorted(((k, s) for k, s in pairs if s is not None), key=lambda x: x[1], reverse=True)
    out = {}
    last_s, last_rank = object(), 0
    for i, (k, s) in enumerate(ordered, 1):
        if s != last_s:
            last_rank, last_s = i, s
        out[k] = last_rank
    return out, len(ordered)


def in_orange_county(lat, lon):
    """True if (lat, lon) is inside the OC outline. Coordinates are used in memory only."""
    la, lo = _num(lat), _num(lon)
    if la is None or lo is None or (la == 0 and lo == 0):
        return False
    inside = False
    j = len(OC_POLYGON) - 1
    for i, (xi, yi) in enumerate(OC_POLYGON):
        xj, yj = OC_POLYGON[j]
        if (yi > la) != (yj > la) and lo < (xj - xi) * (la - yi) / (yj - yi) + xi:
            inside = not inside
        j = i
    return inside


def corescope_ranks(listing):
    """Rank our repeaters from the CoreScope repeater list. Store no other names or coords."""
    our = {pk.lower() for *_, pk in REPEATERS}
    nodes = (listing or {}).get("nodes") or []
    useful, relays = [], []
    oc_useful, oc_relays = [], []
    scores = {}
    for n in nodes:
        if (n or {}).get("role") != "repeater":
            continue
        pk = str(n.get("public_key") or "").lower()
        if not pk:
            continue
        us, rc = _num(n.get("usefulness_score")), _num(n.get("relay_count_24h"))
        if us is not None:
            useful.append((pk, us))
        if rc is not None:
            relays.append((pk, rc))
        if pk not in OC_EXCLUDE_KEYS and in_orange_county(n.get("lat"), n.get("lon")):
            if us is not None:
                oc_useful.append((pk, us))
            if rc is not None:
                oc_relays.append((pk, rc))
        if pk in our:
            grade = n.get("usefulness_grade")
            if grade is not None:
                grade = str(grade).strip().upper() or None
            scores[pk] = {
                "usefulness_grade": grade,
                "usefulness_score": us,
                "traffic_share_score": _num(n.get("traffic_share_score")),
                "bridge_score": _num(n.get("bridge_score")),
                "coverage_score": _num(n.get("coverage_score")),
                "redundancy_score": _num(n.get("redundancy_score")),
            }
    u_rank, u_total = competition_ranks(useful)
    r_rank, r_total = competition_ranks(relays)
    oc_u_rank, oc_u_total = competition_ranks(oc_useful)
    oc_r_rank, oc_r_total = competition_ranks(oc_relays)
    # Prefer counts.repeaters / total from the API when present
    total = None
    counts = (listing or {}).get("counts") or {}
    for cand in (counts.get("repeaters"), (listing or {}).get("total"), u_total, r_total):
        try:
            total = int(cand)
            if total > 0:
                break
        except (TypeError, ValueError):
            continue
    out = {}
    for pk, row in scores.items():
        row = dict(row)
        row["usefulness_rank"] = u_rank.get(pk)
        row["relay_rank"] = r_rank.get(pk)
        row["ranked_of"] = total
        if pk in oc_u_rank or pk in oc_r_rank:
            row["oc_usefulness_rank"] = oc_u_rank.get(pk)
            row["oc_relay_rank"] = oc_r_rank.get(pk)
            row["oc_ranked_of"] = oc_u_total if pk in oc_u_rank else oc_r_total
        out[pk] = row
    return out, total


def scores_from_node(node):
    if not isinstance(node, dict):
        return {}
    grade = node.get("usefulness_grade")
    if grade is not None:
        grade = str(grade).strip().upper() or None
    return {
        "usefulness_grade": grade,
        "usefulness_score": _num(node.get("usefulness_score")),
        "traffic_share_score": _num(node.get("traffic_share_score")),
        "bridge_score": _num(node.get("bridge_score")),
        "coverage_score": _num(node.get("coverage_score")),
        "redundancy_score": _num(node.get("redundancy_score")),
    }


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:  # noqa: BLE001
        return default


def write_json(path, payload):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(payload, fh, indent=1)
        fh.write("\n")


def update_history(history, slug, now, relays):
    if relays is None:
        return history.get(slug) or []
    cutoff = (now - timedelta(days=HISTORY_DAYS)).isoformat().replace("+00:00", "Z")
    rows = [r for r in (history.get(slug) or []) if r.get("t") and r["t"] >= cutoff]
    last = rows[-1] if rows else None
    stamp = now.isoformat(timespec="seconds").replace("+00:00", "Z")
    if last and last.get("relays_24h") == relays:
        # refresh timestamp on same value at most every 3 hours to keep a readable sparkline
        last_t = parse_ts(last.get("t"))
        if last_t and (now - last_t).total_seconds() < 3 * 3600:
            return rows
    rows.append({"t": stamp, "relays_24h": int(relays)})
    return rows[-200:]


def fmt_rly(n):
    try:
        n = int(n)
    except (TypeError, ValueError):
        return "—"
    if n >= 1000:
        s = f"{n / 1000:.1f}k"
        return s.replace(".0k", "k")
    return str(n)


def main():
    now = datetime.now(timezone.utc)
    list_url = f"{BASE}/api/nodes?role=repeater&limit=2000"
    urls = [list_url]
    for _n, _s, _g, pk in REPEATERS:
        b = f"{BASE}/api/nodes/{pk}"
        urls += [b, b + "/reach", b + "/neighbors", b + "/health", b + "/analytics?days=7"]
    results = {}

    def job(u):
        try:
            return u, get_json(u), None
        except Exception as exc:  # noqa: BLE001
            return u, None, f"{type(exc).__name__}: {exc}"[:120]

    with ThreadPoolExecutor(max_workers=2) as ex:
        for u, data, err in ex.map(job, urls):
            results[u] = (data, err)

    list_d, list_e = results[list_url]
    rank_map, rank_total = {}, None
    if list_d is not None:
        rank_map, rank_total = corescope_ranks(list_d)
        if list_d.get("has_more"):
            errors_early = [f"repeater list: truncated ({len((list_d or {}).get('nodes') or [])} of {list_d.get('total')})"]
        else:
            errors_early = []
    else:
        errors_early = [f"repeater list: {list_e}"]

    old = {}
    try:
        old = {r["slug"]: r for r in load_json(OUT, {}).get("repeaters", [])}
    except Exception:  # noqa: BLE001
        old = {}
    history = load_json(HISTORY, {})
    if not isinstance(history, dict):
        history = {}

    reps, errors = [], list(errors_early)
    for name, short, slug, pk in REPEATERS:
        b = f"{BASE}/api/nodes/{pk}"
        node_d, node_e = results[b]
        reach_d, reach_e = results[b + "/reach"]
        neigh_d, neigh_e = results[b + "/neighbors"]
        health_d, health_e = results[b + "/health"]
        anal_d, anal_e = results[b + "/analytics?days=7"]
        prev = old.get(slug, {}) or {}
        e = {"name": name, "short": short, "slug": slug, "pubkey": pk,
             "corescope_url": f"{BASE}/#/nodes/{pk}"}
        if node_d and isinstance(node_d.get("node"), dict):
            n = node_d["node"]
            lh = parse_ts(n.get("last_heard") or n.get("last_seen"))
            e.update({
                "last_heard": lh.isoformat().replace("+00:00", "Z") if lh else None,
                "online": bool(lh and (now - lh).total_seconds() < OFFLINE_AFTER_H * 3600),
                "relays_24h": n.get("relay_count_24h"),
                "relays_1h": n.get("relay_count_1h"),
                "status_stale": False,
            })
            e.update(scores_from_node(n))
        else:
            errors.append(f"{short} node: {node_e}")
            for k in ("last_heard", "relays_24h", "relays_1h"):
                e[k] = prev.get(k)
            lh = parse_ts(e.get("last_heard"))
            e["online"] = bool(lh and (now - lh).total_seconds() < OFFLINE_AFTER_H * 3600)
            e["status_stale"] = True
            # scores may still be filled from the repeater list below

        ranked = rank_map.get(pk.lower()) or {}
        for k, v in ranked.items():
            if v is not None or e.get(k) is None:
                e[k] = v
        if e.get("ranked_of") is None and rank_total:
            e["ranked_of"] = rank_total

        if reach_d is not None:
            e.update(reach_metrics(reach_d))
            e["reach_stale"] = False
        else:
            errors.append(f"{short} reach: {reach_e}")
            for k in ("heard_nodes", "two_way", "max_link_mi",
                      "neighbor_degree", "neighbor_rank", "neighbor_ranked_of"):
                e[k] = prev.get(k)
            e["reach_stale"] = True

        if neigh_d is not None:
            e.update(snr_metrics(neigh_d))
            e["snr_stale"] = False
        else:
            errors.append(f"{short} neighbors: {neigh_e}")
            for k in ("snr_median", "snr_top", "snr_count", "snr_hist"):
                e[k] = prev.get(k)
            e["snr_stale"] = True

        obs = health_observers(health_d)
        if obs is not None:
            e["observers"] = obs
            e["observers_stale"] = False
        else:
            if health_e:
                errors.append(f"{short} health: {health_e}")
            # fall back to reach direct_observers, then previous
            e["observers"] = e.pop("reach_observers", None)
            if e["observers"] is None:
                e["observers"] = prev.get("observers")
            e["observers_stale"] = e["observers"] is not None and health_d is None
        e.pop("reach_observers", None)

        av = avail_pct(anal_d)
        if av is not None:
            e["avail_pct"] = av
            e["avail_stale"] = False
        else:
            if anal_e:
                errors.append(f"{short} analytics: {anal_e}")
            e["avail_pct"] = prev.get("avail_pct")
            e["avail_stale"] = True

        history[slug] = update_history(history, slug, now, e.get("relays_24h"))
        e["relays_spark"] = [int(r["relays_24h"]) for r in history[slug][-MAX_SPARK:] if r.get("relays_24h") is not None]
        reps.append(e)

    write_json(HISTORY, history)
    order = ["saigon", "wayne", "funky", "lakemathews", "wardcamp"]
    ordered = [next(r for r in reps if r["slug"] == s) for s in order if any(r["slug"] == s for r in reps)]
    summary = "REED mesh: " + ", ".join(
        f"{r['short']} {fmt_rly(r.get('relays_24h'))} rly/24h" if i == 0 else f"{r['short']} {fmt_rly(r.get('relays_24h'))}"
        for i, r in enumerate(ordered)
    )
    ranking = {
        "source": BASE,
        "list": "role=repeater",
        "repeaters_total": rank_total,
        "oc": "Orange County rank: same CoreScope usefulness_score and relay_count_24h, ranked only among role=repeater nodes whose advertised position falls inside Orange County, CA (county outline test; positions are not stored). Lake Mathews (Riverside County) is excluded.",
        "usefulness": "CoreScope usefulness_score (grade is CoreScope usefulness_grade)",
        "relays": "CoreScope relay_count_24h among role=repeater",
        "neighbors": "CoreScope all-time neighbor_degree rank among nodes with edges (importance.degree_rank / nodes_with_edges from /reach)",
    }
    payload = {
        "repeaters": reps,
        "order": order,
        "summary": summary,
        "errors": errors,
        "offline_after_hours": OFFLINE_AFTER_H,
        "snr_bins": list(SNR_BINS),
        "source": BASE,
        "ranking": ranking,
    }
    old_full = load_json(OUT, {})
    same = {k: v for k, v in old_full.items() if k != "updated_at"} == payload
    payload["updated_at"] = old_full.get("updated_at") if same and old_full.get("updated_at") else now.isoformat(timespec="seconds").replace("+00:00", "Z")
    payload = {"updated_at": payload.pop("updated_at"), **payload}
    if all(r.get("last_heard") is None and r.get("relays_24h") is None for r in reps):
        print("All fetches failed; keeping old data.json", file=sys.stderr)
        return 1
    write_json(OUT, payload)
    print(payload["summary"])
    for err in errors:
        print("warn:", err, file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
