"""Grafana JSON primitives: plain dicts in, plain dicts out.

Everything here is generic Grafana/Prometheus plumbing. House style lives in
conventions.py, per-dashboard content one level up.
"""

import copy
import json

__all__ = [
    "ALERTS_ANNOTATION", "ALL", "BUILTIN_ANNOTATION", "DATASOURCE", "GRID_WIDTH", "NODE",
    "PLUGIN_VERSION", "REQUIRES", "SCHEMA_VERSION", "SEL", "SELF_UID", "dashboard", "ds",
    "flatten", "nav_link", "pack", "panel", "patch", "ratio", "row", "sel", "target",
    "variable_custom", "variable_datasource", "variable_query", "variable_textbox",
]

GRID_WIDTH = 24
SELF_UID = "${__self__}"  # placeholder for "this board", resolved by dashboard()
PLUGIN_VERSION = "12.0.0"
SCHEMA_VERSION = 39
NODE = {"job": "~$job", "instance": "~$instance"}  # the fleet filter every series carries
DATASOURCE = {"type": "prometheus", "uid": "${datasource}"}

REQUIRES = [
    {"type": "grafana", "id": "grafana", "name": "Grafana", "version": "10.0.0"},
    {"type": "datasource", "id": "prometheus", "name": "Prometheus", "version": "1.0.0"},
]

BUILTIN_ANNOTATION = {
    "builtIn": 1,
    "datasource": {"type": "grafana", "uid": "-- Grafana --"},
    "enable": True,
    "hide": True,
    "iconColor": "rgba(0, 211, 255, 1)",
    "name": "Annotations & Alerts",
    "type": "dashboard",
}

# Every board paints the alerts of metrics/prometheus/rules on its own panels. Scoped by $job
# only: chain-level alerts carry no instance label, so an instance filter would hide them.
ALERTS_ANNOTATION = {
    "datasource": DATASOURCE,
    "enable": True,
    "hide": False,
    "iconColor": "red",
    "name": "Firing alerts",
    "tagKeys": "severity,instance",
    "target": {"expr": 'ALERTS{alertstate="firing", job=~"$job"}',
               "interval": "", "refId": "Anno"},
    "textFormat": "{{severity}}: {{instance}}",
    "titleFormat": "{{alertname}}",
}


def ds():
    return dict(DATASOURCE)


MATCHERS = (("!~", "!~"), ("!", "!="), ("~", "=~"))


def sel(**labels):
    """Label matchers in the order written; '~', '!' and '!~' prefixes pick the operator.

    A list value repeats the label (`chain=["master", "~$chain"]`). Every selector opens
    with the fleet filter, so spread `**NODE` first and let the panel's own labels follow.
    """
    def one(name, value):
        for prefix, op in MATCHERS:
            if value.startswith(prefix):
                return f'{name}{op}"{value[len(prefix):]}"'
        return f'{name}="{value}"'

    pairs = ((n, v) for n, vs in labels.items() for v in (vs if isinstance(vs, list) else [vs]))
    return "{" + ",".join(one(n, v) for n, v in pairs) + "}"


SEL = sel(**NODE)


def ratio(numerator, denominator):
    """Guarded division: no series where the denominator is zero or absent."""
    return f"({numerator}) / ({denominator} > 0)"


def patch(base, overrides):
    """Deep merge: dicts merge key-wise, every other value replaces."""
    if not overrides:
        return base
    out = copy.deepcopy(base)
    for key, value in overrides.items():
        old = out.get(key)
        mergeable = isinstance(value, dict) and isinstance(old, dict)
        out[key] = patch(old, value) if mergeable else copy.deepcopy(value)
    return out


def nav_link(*, title="TON dashboards", tag="ton"):
    """The dashboards drop-down every board carries in its links bar."""
    return {
        "title": title,
        "type": "dashboards",
        "tags": [tag],
        "asDropdown": True,
        "includeVars": True,
        "keepTime": True,
        "icon": "external link",
        "targetBlank": False,
    }


def target(expr, *, ref_id="A", legend=None, instant=False, range_=None, bare=False, **extra):
    """A Prometheus query. bare=True drops the editor keys (the overlay-target shape)."""
    out = {"refId": ref_id, "expr": expr, "datasource": ds()}
    if not bare:
        out["editorMode"] = "code"
        out["range"] = (not instant) if range_ is None else range_
        out["instant"] = instant
    if legend is not None:
        out["legendFormat"] = legend
    out.update({k: v for k, v in extra.items() if v is not None})
    return out


def panel(type, title, description, *, unit, w, h, targets, id, x=None, y=None,
          defaults=None, field_overrides=(), options=None, overrides=None, **extra):
    """Panel skeleton. `description` is positional because a panel without one ships blind."""
    if not (description or "").strip():
        raise ValueError(f"panel {title!r} has no description")
    body = {
        "id": id,
        "type": type,
        "title": title,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "datasource": ds(),
        "fieldConfig": {
            "defaults": {"unit": unit, **(defaults or {})},
            "overrides": copy.deepcopy(list(field_overrides)),
        },
        "options": copy.deepcopy(options or {}),
        "targets": list(targets),
        "pluginVersion": PLUGIN_VERSION,
        "transparent": False,
        "description": description,
    }
    body.update(copy.deepcopy(extra))
    return patch(body, overrides)


def row(title, *, id, panels=(), collapsed=False, repeat=None):
    out = {
        "collapsed": collapsed,
        "gridPos": {"h": 1, "w": GRID_WIDTH, "x": None, "y": None},
        "id": id,
        "panels": list(panels),
        "title": title,
        "type": "row",
    }
    if repeat:
        out["repeat"] = repeat
    return out


def flatten(panels):
    """Grafana stores an expanded row's panels as siblings; boards nest them for readability."""
    out = []
    for p in panels:
        if p.get("type") == "row" and not p["collapsed"] and p["panels"]:
            out.append(dict(p, panels=[]))
            out.extend(flatten(p["panels"]))
        else:
            out.append(p)
    return out


def pack(panels, top=0):
    """Flow panels left to right, wrapping at 24 columns; an explicit x or y always wins.

    A row starts below everything placed so far, so a hand-positioned panel that
    reaches further down still pushes the next row out of its way.
    """
    y, x, band, floor = top, 0, 0, top
    for p in panels:
        g = p["gridPos"]
        if p["type"] == "row":
            g["x"], g["y"] = 0, floor
            if p["collapsed"]:
                pack(p["panels"], floor + 1)
            y, x, band, floor = floor + 1, 0, 0, floor + 1
            continue
        if g["x"] is None and x + g["w"] > GRID_WIDTH:
            y, x, band = y + band, 0, 0
        x = x if g["x"] is None else g["x"]
        g["x"], g["y"] = x, y if g["y"] is None else g["y"]
        x, band = x + g["w"], max(band, g["h"])
        floor = max(floor, g["y"] + g["h"])
    return panels


def variable_datasource(name, *, label, description, query="prometheus"):
    return {
        "current": {},
        "description": description,
        "hide": 0,
        "includeAll": False,
        "label": label,
        "multi": False,
        "name": name,
        "options": [],
        "query": query,
        "refresh": 1,
        "regex": "",
        "skipUrlSync": False,
        "type": "datasource",
    }


def variable_query(name, *, label, query, description=None, refresh=2, sort=1, multi=True,
                   include_all=True, extra=None):
    out = {
        "name": name,
        "label": label,
        "type": "query",
        "datasource": ds(),
        "query": {"qryType": 1, "query": query,
                  "refId": "PrometheusVariableQueryEditor-VariableQuery"},
        "refresh": refresh,
        "sort": sort,
        "multi": multi,
        "includeAll": include_all,
        "current": {"text": ["All"], "value": ["$__all"]} if include_all else {},
        "options": [],
        "regex": "",
        "hide": 0,
        "skipUrlSync": False,
    }
    if description is not None:
        out["description"] = description
    return patch(out, extra)


ALL = ("All", "$__all")


def variable_custom(name, *, label, choices, selected, description, include_all=False,
                    all_value=None, multi=False, extra=None):
    """choices: (text, value) pairs, or bare strings when the text is the value."""
    pairs = [(c, c) if isinstance(c, str) else c for c in choices]
    plain = all(text == value for text, value in pairs)
    query = (",".join(t for t, _ in pairs) if plain
             else ", ".join(f"{t} : {v}" for t, v in pairs))
    options = ([ALL] if include_all else []) + pairs
    out = {
        "name": name,
        "label": label,
        "type": "custom",
        "query": query,
        "options": [{"text": t, "value": v, "selected": t == selected} for t, v in options],
        "current": {"text": selected, "value": dict(options)[selected]},
        "includeAll": include_all,
        "multi": multi,
        "hide": 0,
        "description": description,
    }
    if all_value is not None:
        out["allValue"] = all_value
    return patch(out, extra)


def variable_textbox(name, *, label, value, description):
    return {
        "name": name,
        "label": label,
        "type": "textbox",
        "description": description,
        "query": value,
        "current": {"selected": True, "text": value, "value": value},
        "hide": 0,
        "options": [{"selected": True, "text": value, "value": value}],
        "skipUrlSync": False,
    }


def dashboard(uid, title, tags, variables, panels, *, refresh, version,
              time=("now-30m", "now"), timezone="browser", graph_tooltip=1,
              links=None, annotations=(BUILTIN_ANNOTATION, ALERTS_ANNOTATION),
              schema_version=SCHEMA_VERSION,
              editable=True, live_now=False, fiscal_year_start_month=0, week_start="", extra=None):
    board = patch({
        "uid": uid,
        "title": title,
        "tags": list(tags),
        "timezone": timezone,
        "editable": editable,
        "schemaVersion": schema_version,
        "refresh": refresh,
        "time": {"from": time[0], "to": time[1]},
        "graphTooltip": graph_tooltip,
        "liveNow": live_now,
        "fiscalYearStartMonth": fiscal_year_start_month,
        "weekStart": week_start,
        "version": version,
        "__requires": copy.deepcopy(REQUIRES),
        "annotations": {"list": copy.deepcopy(list(annotations))},
        "links": copy.deepcopy(list(links)) if links is not None else [nav_link()],
        "templating": {"list": list(variables)},
        "panels": pack(flatten(panels)),
    }, extra)
    return json.loads(json.dumps(board).replace(SELF_UID, uid))
