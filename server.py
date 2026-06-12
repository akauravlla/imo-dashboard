"""
IMO Escalations dashboard — standalone Flask server.

Queries StarRocks on every GET / and returns a self-contained HTML page.
No Canvas, no auth.  Deploy to Render / Railway / Fly.io and share the URL.

Required environment variables
-------------------------------
  STARROCKS_HOST
  STARROCKS_PORT      (default 9030)
  STARROCKS_USERNAME
  STARROCKS_PASSWORD
"""

import os
import re
import json
import html as html_module
from collections import defaultdict
from datetime import datetime, timezone

from flask import Flask, Response

app = Flask(__name__)

# ── StarRocks connection ───────────────────────────────────────────────────────

def _connect():
    host     = os.environ["STARROCKS_HOST"]
    port     = int(os.environ.get("STARROCKS_PORT", "9030"))
    user     = os.environ["STARROCKS_USERNAME"]
    password = os.environ["STARROCKS_PASSWORD"]

    try:
        import pymysql
        return pymysql.connect(
            host=host, port=port, user=user, password=password,
            charset="utf8mb4", connect_timeout=30,
            cursorclass=pymysql.cursors.Cursor,
        )
    except ImportError:
        pass

    import mysql.connector
    return mysql.connector.connect(
        host=host, port=port, user=user, password=password,
        connection_timeout=30,
    )


SQL = """
SELECT
  di.created_datetime AS created_date,
  COALESCE(
    region_obj.object_names[1],
    CASE
      WHEN region_cf.cleaned_field_value LIKE '%1159969%' THEN 'Denton, TX - 3PL'
      WHEN region_cf.cleaned_field_value LIKE '%1162463%' THEN 'US-CSZ02'
      WHEN region_cf.cleaned_field_value LIKE '%1163751%' THEN 'US-Dalton GA-1PL'
      WHEN region_cf.cleaned_field_value LIKE '%1164382%' THEN 'Wolfforth 1PL'
      WHEN region_cf.cleaned_field_value LIKE '%1173734%' THEN 'Schertz TX - 3PL'
      WHEN region_cf.cleaned_field_value LIKE '%1173738%' THEN 'US-Wolfforth - 1PL'
      WHEN region_cf.cleaned_field_value LIKE '%1173739%' THEN 'Arvato 3PL'
    END
  ) AS site_code,
  nsim.cleaned_field_value AS nsim_identifier,
  di.issue_key,
  di.summary,
  CASE
    WHEN ds.status_category = 'Done' THEN 'Resolved'
    ELSE ds.status_category
  END AS escalation_status,
  COALESCE(
    blocked_obj.object_names[1],
    CASE
      WHEN blocked_cf.cleaned_field_value LIKE '%1133089%' THEN 'Quarantine (do not receive until resolved)'
      WHEN blocked_cf.cleaned_field_value LIKE '%1133090%' THEN 'Receiving Hold (receive in "Receiving Hold" bin in NSIM)'
      WHEN blocked_cf.cleaned_field_value LIKE '%1133091%' THEN 'No Hold (need admin support only)'
    END
  ) AS hold_status,
  CAST(qiv.cleaned_field_value AS DOUBLE) AS quarantined_inventory_value_usd,
  COALESCE(
    CASE
      WHEN vendor_cf.cleaned_field_value LIKE '%1133028%' THEN 'Proficium'
      WHEN vendor_cf.cleaned_field_value LIKE '%1133029%' THEN 'Dell'
      WHEN vendor_cf.cleaned_field_value LIKE '%1133030%' THEN 'Molex'
      WHEN vendor_cf.cleaned_field_value LIKE '%1133031%' THEN 'Cisco'
      WHEN vendor_cf.cleaned_field_value LIKE '%1133032%' THEN 'NVIDIA'
      WHEN vendor_cf.cleaned_field_value LIKE '%1133033%' THEN 'Vertiv'
      WHEN vendor_cf.cleaned_field_value LIKE '%1133034%' THEN 'SMC'
      WHEN vendor_cf.cleaned_field_value LIKE '%1133035%' THEN 'Luma Optics'
      WHEN vendor_cf.cleaned_field_value LIKE '%1133036%' THEN 'Graybar'
      WHEN vendor_cf.cleaned_field_value LIKE '%1133037%' THEN 'FS.com'
      WHEN vendor_cf.cleaned_field_value LIKE '%1133038%' THEN 'Avnet'
    END,
    po_vendor.vendor_name
  ) AS vendor,
  di.resolution_datetime AS resolution_date,
  'Jira' AS data_source
FROM staging_jira.dim_issue di
LEFT JOIN staging_jira.dim_issue_type dit
  ON di.dim_issue_type_id = dit.dim_issue_type_id
LEFT JOIN staging_jira.dim_status ds
  ON di.dim_status_id = ds.dim_status_id
LEFT JOIN staging_jira.dim_resolution dr
  ON di.dim_resolution_id = dr.dim_resolution_id
LEFT JOIN staging_jira.fact_issue_objects blocked_obj
  ON di.dim_issue_id = blocked_obj.dim_issue_id
  AND blocked_obj.field_key = 'customfield_15766'
LEFT JOIN staging_jira.stg_issue_customfields blocked_cf
  ON di.dim_issue_id = blocked_cf.dim_issue_id
  AND blocked_cf.field_key = 'customfield_15766'
LEFT JOIN staging_jira.stg_issue_customfields nsim
  ON di.dim_issue_id = nsim.dim_issue_id
  AND nsim.field_key = 'customfield_18388'
LEFT JOIN staging_jira.stg_issue_customfields qiv
  ON di.dim_issue_id = qiv.dim_issue_id
  AND qiv.field_key = 'customfield_18365'
LEFT JOIN staging_jira.fact_issue_objects region_obj
  ON di.dim_issue_id = region_obj.dim_issue_id
  AND region_obj.field_key = 'customfield_14732'
LEFT JOIN staging_jira.stg_issue_customfields region_cf
  ON di.dim_issue_id = region_cf.dim_issue_id
  AND region_cf.field_key = 'customfield_14732'
LEFT JOIN staging_jira.stg_issue_customfields vendor_cf
  ON di.dim_issue_id = vendor_cf.dim_issue_id
  AND vendor_cf.field_key = 'customfield_17116'
LEFT JOIN (
  SELECT po_number, MAX(vendor_name) AS vendor_name
  FROM model_supply_chain.fact_open_po_snapshot
  WHERE po_number IS NOT NULL
  GROUP BY po_number
) po_vendor ON nsim.cleaned_field_value = po_vendor.po_number
WHERE di.dim_project_id = 14662
  AND dit.issue_type_name <> 'Task'

UNION ALL

SELECT
  created_date, site_code, nsim_identifier, issue_key, summary,
  escalation_status, hold_status, quarantined_inventory_value_usd,
  vendor, resolution_date, 'Legacy Spreadsheet' AS data_source
FROM intake_google.imo_escalations_legacy
"""


def _fetch():
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute(SQL)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()], None
    except Exception as exc:
        return [], str(exc)
    finally:
        conn.close()


# ── Data processing ────────────────────────────────────────────────────────────

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
SEP = "\x00"


def _date(val):
    if not val:
        return None
    s = str(val)[:10]
    return s if DATE_RE.match(s) else None


def _pre_filter(r):
    hold = (r["hold_status"] or "").lower()
    return ("quarantine" in hold or "receiving hold" in hold) and r["escalation_status"] != "Resolved"


def _loc_ven(rows):
    m: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for r in rows:
        if r["quarantined_inventory_value_usd"] is None:
            continue
        m[r["site_code"] or "(blank)"][r["vendor"] or "(blank)"] += float(r["quarantined_inventory_value_usd"])
    groups = []
    for sc, vm in m.items():
        vendors = sorted([{"vendor": v, "total": t} for v, t in vm.items()], key=lambda x: -x["total"])
        groups.append({"site_code": sc, "vendors": vendors, "locTotal": sum(v["total"] for v in vendors)})
    return sorted(groups, key=lambda g: -g["locTotal"])


def _pos(rows, loc_order):
    rank = {l: i for i, l in enumerate(loc_order)}
    om: dict[str, float] = {}
    order = []
    for r in rows:
        if r["quarantined_inventory_value_usd"] is None:
            continue
        k = SEP.join([r["site_code"] or "(blank)", r["vendor"] or "(blank)", r["nsim_identifier"] or "(blank)"])
        if k not in om:
            order.append(k)
            om[k] = 0.0
        om[k] += float(r["quarantined_inventory_value_usd"])
    lv_tot: dict[str, float] = defaultdict(float)
    for r in rows:
        if r["quarantined_inventory_value_usd"] is None:
            continue
        lv_tot[SEP.join([r["site_code"] or "(blank)", r["vendor"] or "(blank)"])] += float(r["quarantined_inventory_value_usd"])

    def key(k):
        p = k.split(SEP)
        return (rank.get(p[0], 9999), -lv_tot.get(SEP.join(p[:2]), 0), k)

    result, pl, plv = [], "", ""
    for k in sorted(order, key=key):
        p = k.split(SEP)
        lv = SEP.join(p[:2])
        result.append({"site_code": p[0], "vendor": p[1], "nsim": p[2],
                        "total": om[k], "showLoc": p[0] != pl, "showVen": lv != plv})
        pl, plv = p[0], lv
    return result


def _chart(rows):
    ds = set()
    for r in rows:
        cd, rd = _date(r["created_date"]), _date(r["resolution_date"])
        if cd: ds.add(cd)
        if rd: ds.add(rd)
    dates = sorted(ds)
    opened: dict[str, int] = defaultdict(int)
    closed: dict[str, int] = defaultdict(int)
    for r in rows:
        cd, rd = _date(r["created_date"]), _date(r["resolution_date"])
        if cd: opened[cd] += 1
        if rd: closed[rd] += 1
    delta: dict[str, int] = {}
    cum = 0
    for d in dates:
        cum += opened.get(d, 0) - closed.get(d, 0)
        delta[d] = cum
    return [{"date": d, "opened": opened.get(d, 0), "closed": closed.get(d, 0), "runningDelta": delta[d]} for d in dates]


# ── HTML builder ───────────────────────────────────────────────────────────────

def _esc(s): return html_module.escape(str(s), quote=True)
def _usd(v): return "${:,.0f}".format(v)


def _build_html(rows, error, generated_at):
    pf = [r for r in rows if _pre_filter(r)]
    lgs = _loc_ven(pf)
    gt = sum(g["locTotal"] for g in lgs)
    po = _pos(pf, [g["site_code"] for g in lgs])
    pg = sum(r["total"] for r in po)
    cd = _chart(rows)

    locs = [g["site_code"] for g in lgs]
    vens = sorted({v["vendor"] for g in lgs for v in g["vendors"]})

    loc_opts = "\n".join(f'<option value="{_esc(l)}">{_esc(l)}</option>' for l in locs)
    ven_opts = "\n".join(f'<option value="{_esc(v)}">{_esc(v)}</option>' for v in vens)
    err_html = f'<div class="error-banner"><strong>Query error:</strong> {_esc(error)}</div>' if error else ""

    lgs_js = json.dumps([{"site_code": g["site_code"],
                           "vendors": [{"vendor": v["vendor"], "total": v["total"]} for v in g["vendors"]],
                           "locTotal": g["locTotal"]} for g in lgs])
    po_js  = json.dumps([{"site_code": r["site_code"], "vendor": r["vendor"],
                           "nsim": r["nsim"], "total": r["total"]} for r in po])
    cd_js  = json.dumps(cd)

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>IMO Escalations – CoreWeave Supply Chain</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"></script>
  <script src="https://cdn.jsdelivr.net/npm/chartjs-plugin-annotation@3.0.1/dist/chartjs-plugin-annotation.min.js"></script>
  <style>
    *,*::before,*::after{{box-sizing:border-box}}
    html,body{{height:100%;overflow:hidden;margin:0}}
    body{{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;font-size:14px;background:#060912;color:#e2e8f0;display:flex;flex-direction:column}}
    .hdr{{flex-shrink:0;display:flex;align-items:center;gap:24px;padding:12px 32px;border-bottom:1px solid rgba(255,255,255,.22);background:#060912}}
    .tabs{{display:flex;gap:6px}}
    .tab{{padding:6px 12px;border:none;border-radius:6px;cursor:pointer;font-size:13px;font-weight:500;background:transparent;color:#94a3b8;transition:all .15s}}
    .tab:hover{{background:rgba(59,94,255,.08);color:#cbd5e1}}
    .tab.on{{background:rgba(59,94,255,.15);color:#93c5fd}}
    .hdr-r{{margin-left:auto;font-size:13px;font-weight:500;color:#cbd5e1;white-space:nowrap;flex-shrink:0}}
    .pane{{flex:1;display:flex;flex-direction:column;min-height:0;padding:20px 32px}}
    .gone{{display:none!important}}
    .title{{text-align:center;font-size:22px;font-weight:500;letter-spacing:.08em;color:#f1f5f9;margin-bottom:16px;flex-shrink:0}}
    .error-banner{{flex-shrink:0;margin-bottom:16px;border:1px solid rgba(239,68,68,.3);background:rgba(239,68,68,.1);border-radius:8px;padding:12px 16px;font-size:13px;color:#fca5a5}}
    .fbar{{display:flex;flex-wrap:wrap;gap:16px;align-items:center;margin-bottom:16px;flex-shrink:0}}
    .flbl{{display:flex;align-items:center;gap:8px;font-size:13px;color:#94a3b8}}
    .fsel{{border:1px solid rgba(255,255,255,.2);border-radius:6px;padding:6px 12px;font-size:13px;background:#0C1428;color:#e2e8f0;cursor:pointer;outline:none;appearance:none;min-width:150px}}
    .fsel:focus{{border-color:rgba(59,94,255,.5)}}
    .clr{{font-size:12px;color:#60a5fa;background:none;border:none;cursor:pointer;padding:0}}
    .clr:hover{{color:#93c5fd}}
    .two{{flex:1;min-height:0;display:flex;gap:24px}}
    .pl{{width:44%;flex-shrink:0;display:flex;flex-direction:column;min-height:0}}
    .pr{{flex:1;display:flex;flex-direction:column;min-height:0}}
    .tb{{display:flex;flex-direction:column;min-height:0;flex:1}}
    .tb h2{{font-size:13px;font-weight:600;color:#f1f5f9;margin:0 0 4px}}
    .tb p{{font-size:11px;color:#94a3b8;margin:0 0 12px}}
    .tf{{flex:1;min-height:0;border:1px solid rgba(255,255,255,.22);border-radius:8px;overflow:hidden;display:flex;flex-direction:column;background:#080E1C;box-shadow:0 0 30px rgba(59,94,255,.06)}}
    .ts{{flex:1;min-height:0;overflow-y:auto;scrollbar-width:thin;scrollbar-color:rgba(255,255,255,.12) transparent}}
    .ts::-webkit-scrollbar{{width:6px}}
    .ts::-webkit-scrollbar-thumb{{background:rgba(255,255,255,.12);border-radius:3px}}
    table{{width:100%;border-collapse:collapse}}
    th{{padding:8px 12px;text-align:left;font-size:11px;font-weight:600;color:#60a5fa;background:#060912;border-bottom:1px solid rgba(255,255,255,.22);white-space:nowrap;position:sticky;top:0;z-index:10}}
    th.r{{text-align:right}}
    td{{padding:6px 12px;font-size:11px;color:#cbd5e1;border-bottom:1px solid rgba(255,255,255,.05);white-space:nowrap}}
    td.r{{text-align:right;font-variant-numeric:tabular-nums}}
    td.ck{{cursor:pointer;user-select:none}}
    td.sel{{color:#93c5fd;font-weight:500}}
    tr.r0{{background:#080E1C}}
    tr.r1{{background:rgba(255,255,255,.015)}}
    tr.rs{{background:rgba(59,94,255,.14)}}
    tr.rb td:first-child{{border-top:1px solid rgba(255,255,255,.12)}}
    tr:hover{{background:rgba(59,94,255,.07)}}
    .gt{{flex-shrink:0;border-top:2px solid rgba(59,94,255,.3);background:rgba(59,94,255,.1);padding:8px 12px;display:flex;align-items:center;justify-content:space-between}}
    .gt span{{font-size:11px;font-weight:700;color:#f1f5f9}}
    .gt .a{{font-variant-numeric:tabular-nums}}
    .tip{{flex-shrink:0;margin-bottom:16px;border-radius:8px;border:1px solid rgba(255,255,255,.22);border-left:2px solid rgba(59,94,255,.5);background:#0A1020;padding:12px 16px;font-size:11px;color:#cbd5e1;line-height:1.6}}
    .tip strong{{color:#fff}}
    .sh{{margin-top:8px;flex-shrink:0;font-size:11px;color:#94a3b8;font-style:italic;display:none}}
    .cf{{display:flex;flex-wrap:wrap;align-items:center;gap:16px;margin-bottom:20px;flex-shrink:0}}
    .dlbl{{display:flex;align-items:center;gap:8px;font-size:13px;color:#e2e8f0}}
    .di{{border:1px solid rgba(255,255,255,.2);border-radius:6px;padding:6px 12px;font-size:13px;background:#0C1428;color:#e2e8f0;cursor:pointer;outline:none;color-scheme:dark}}
    .di:focus{{border-color:rgba(59,94,255,.5)}}
    .rb2{{font-size:12px;color:#60a5fa;background:none;border:none;cursor:pointer;padding:0;display:none}}
    .rb2:hover{{color:#93c5fd}}
    .ds{{margin-left:auto;font-size:11px;color:#cbd5e1}}
    .ca{{flex:1;min-height:0;display:flex;flex-direction:column}}
    .cw{{flex:1;min-height:0;position:relative}}
    #ec{{position:absolute!important;width:100%!important;height:100%!important}}
    .leg{{display:flex;align-items:center;justify-content:center;gap:24px;margin-top:8px;flex-shrink:0;font-size:11px;color:#e2e8f0}}
    .li{{display:flex;align-items:center;gap:6px}}
    .ls{{display:inline-block;width:12px;height:12px;border-radius:2px}}
    .ll{{display:inline-block;width:24px;height:2px}}
    .gen{{position:fixed;bottom:6px;right:10px;font-size:10px;color:#334155;pointer-events:none;z-index:100}}
  </style>
</head>
<body>
  <header class="hdr">
    <svg width="120" height="18" viewBox="0 0 800 121" fill="none" xmlns="http://www.w3.org/2000/svg">
      <path d="M60.5 0C27.1 0 0 27.1 0 60.5S27.1 121 60.5 121 121 93.9 121 60.5 93.9 0 60.5 0zm0 98c-20.7 0-37.5-16.8-37.5-37.5S39.8 23 60.5 23 98 39.8 98 60.5 81.2 98 60.5 98z" fill="white"/>
      <text x="140" y="88" font-family="-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif" font-size="72" font-weight="600" fill="white">CoreWeave</text>
    </svg>
    <div class="tabs">
      <button id="t0" class="tab on" onclick="sw('hold')">Material on Hold</button>
      <button id="t1" class="tab"    onclick="sw('esc')">Escalations Over Time</button>
    </div>
    <span class="hdr-r">Supply Chain Strategy &amp; Transformation</span>
  </header>

  <div id="p0" class="pane" onclick="opc(event)">
    <h1 class="title">Material on Hold Value</h1>
    {err_html}
    <div class="fbar" onclick="event.stopPropagation()">
      <label class="flbl">Location
        <select id="ls" class="fsel" onchange="clF(this.value)">
          <option value="">All Locations</option>{loc_opts}
        </select>
      </label>
      <label class="flbl">Vendor
        <select id="vs" class="fsel" onchange="cvF(this.value)">
          <option value="">All Vendors</option>{ven_opts}
        </select>
      </label>
      <button id="cb" class="clr" style="display:none" onclick="clAll()">Clear filters</button>
    </div>
    <div class="two" onclick="event.stopPropagation()">
      <div class="pl">
        <div class="tb">
          <h2>Material on Hold Value by Location and Vendor</h2>
          <p>(Includes Quarantined and Receiving Hold)</p>
          <div class="tf">
            <div class="ts"><table><thead><tr>
              <th>Location &#x21C5;</th><th>Vendor &#x21C5;</th><th class="r">Est. Quarantine Value</th>
            </tr></thead><tbody id="hb"></tbody></table></div>
            <div class="gt"><span>Grand Total</span><span id="hgt" class="a">{_esc(_usd(gt))}</span></div>
          </div>
        </div>
        <p class="sh" id="sh">Click your selection again to deselect, or click outside the tables to reset.</p>
      </div>
      <div class="pr">
        <div class="tip">
          <strong>Tip:</strong> Single-click a Location or Vendor to view the associated POs below.<br>
          Use <strong>Cmd+Click</strong> (Mac) or <strong>Ctrl+Click</strong> (Windows) for multiple selections.
        </div>
        <div class="tb">
          <h2>POs Linked to Material on Hold</h2>
          <p>(Includes Quarantined and Receiving Hold)</p>
          <div class="tf">
            <div class="ts"><table><thead><tr>
              <th>Location</th><th>Vendor</th><th>PO/TO</th><th class="r">($)</th>
            </tr></thead><tbody id="pb"></tbody></table></div>
            <div class="gt"><span>Grand Total</span><span id="pgt" class="a">{_esc(_usd(pg))}</span></div>
          </div>
        </div>
      </div>
    </div>
  </div>

  <div id="p1" class="pane gone">
    <h1 class="title">Opened and Closed Escalations per Day</h1>
    <div class="cf">
      <label class="dlbl">From <input type="date" id="df" class="di" value="2026-01-01" oninput="uc()"></label>
      <label class="dlbl">To   <input type="date" id="dt" class="di" value=""           oninput="uc()"></label>
      <button id="rb" class="rb2" onclick="rdf()">Reset</button>
      <span class="ds" id="ds">&#8212; days shown</span>
    </div>
    <div class="ca">
      <div class="cw"><canvas id="ec"></canvas></div>
      <div class="leg">
        <span class="li"><span class="ls" style="background:#f87171"></span>Opened Escalations</span>
        <span class="li"><span class="ls" style="background:#4ade80"></span>Closed Escalations</span>
        <span class="li"><span class="ll" style="background:#3B5EFF"></span>Running Delta (Opened &minus; Closed)</span>
      </div>
    </div>
  </div>

  <div class="gen">Data as of {_esc(generated_at)}</div>

  <script>
  const LG={lgs_js},PR={po_js},CD={cd_js};
  let lF='',vF='',sL=new Set(),sV=new Set(),ch=null;

  const $=id=>document.getElementById(id);
  function usd(v){{return new Intl.NumberFormat('en-US',{{style:'currency',currency:'USD',minimumFractionDigits:0,maximumFractionDigits:0}}).format(v);}}
  function fdl(d){{const p=d.split('-');return parseInt(p[1])+'/'+parseInt(p[2])+'/'+p[0].slice(2);}}
  function esc(s){{return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;');}}

  function sw(tab){{
    $('p0').classList.toggle('gone',tab!=='hold');
    $('p1').classList.toggle('gone',tab!=='esc');
    $('t0').classList.toggle('on',tab==='hold');
    $('t1').classList.toggle('on',tab==='esc');
    if(tab==='esc'){{if(!ch)ic();else uc();}}
  }}

  function glg(){{
    let g=LG;
    if(lF)g=g.filter(x=>x.site_code===lF);
    if(vF)g=g.map(x=>({{...x,vendors:x.vendors.filter(v=>v.vendor===vF)}})).filter(x=>x.vendors.length>0);
    return g;
  }}
  function gpr(){{
    let r=PR;
    if(lF)r=r.filter(x=>x.site_code===lF);
    if(vF)r=r.filter(x=>x.vendor===vF);
    if(sL.size||sV.size)r=r.filter(x=>sL.has(x.site_code)||sV.has(x.vendor));
    let pl='',plv='';
    return r.map(x=>{{const lv=x.site_code+'\x00'+x.vendor,out={{...x,sL:x.site_code!==pl,sV:lv!==plv}};pl=x.site_code;plv=lv;return out;}});
  }}

  function rht(){{
    const g=glg();let h='';
    g.forEach((gp,gi)=>gp.vendors.forEach((v,vi)=>{{
      const f=vi===0,ls=sL.has(gp.site_code),vs=sV.has(v.vendor);
      h+='<tr class="'+(ls||vs?'rs':vi%2?'r1':'r0')+(f&&gi>0?' rb':'')+'">'+
        '<td class="ck'+(ls?' sel':'')+'" onclick="cL(event,'+JSON.stringify(gp.site_code)+')">'+( f?esc(gp.site_code):'')+'</td>'+
        '<td class="ck'+(vs?' sel':'')+'" onclick="cV(event,'+JSON.stringify(v.vendor)+')">'+( v.vendor!=='(blank)'?esc(v.vendor):'')+'</td>'+
        '<td class="r">'+esc(usd(v.total))+'</td></tr>';
    }}));
    $('hb').innerHTML=h||'<tr><td colspan="3" style="color:#475569;padding:16px;text-align:center">No data</td></tr>';
    $('hgt').textContent=usd(g.reduce((s,gp)=>s+gp.vendors.reduce((vs,v)=>vs+v.total,0),0));
  }}
  function rpt(){{
    const r=gpr();let h='';
    r.forEach((x,i)=>{{h+='<tr class="'+(i%2?'r1':'r0')+(x.sL&&i>0?' rb':'')+'">'+
      '<td>'+(x.sL?esc(x.site_code):'')+'</td>'+
      '<td>'+(x.sV?(x.vendor!=='(blank)'?esc(x.vendor):''):'')+'</td>'+
      '<td>'+(x.nsim!=='(blank)'?esc(x.nsim):'')+'</td>'+
      '<td class="r">'+esc(usd(x.total))+'</td></tr>';}});
    $('pb').innerHTML=h||'<tr><td colspan="4" style="color:#475569;padding:16px;text-align:center">No data</td></tr>';
    $('pgt').textContent=usd(r.reduce((s,x)=>s+x.total,0));
  }}
  function ush(){{$('sh').style.display=(sL.size||sV.size)?'block':'none';}}
  function ucb(){{$('cb').style.display=(lF||vF)?'inline':'none';}}

  function cL(e,l){{e.stopPropagation();const m=e.metaKey||e.ctrlKey;if(!m)sV=new Set();if(sL.has(l)){{sL.delete(l);}}else{{if(!m)sL=new Set();sL.add(l);}}ush();rht();rpt();}}
  function cV(e,v){{e.stopPropagation();const m=e.metaKey||e.ctrlKey;if(!m)sL=new Set();if(sV.has(v)){{sV.delete(v);}}else{{if(!m)sV=new Set();sV.add(v);}}ush();rht();rpt();}}
  function rs(){{sL=new Set();sV=new Set();ush();rht();rpt();}}
  function opc(e){{if(!e.target.closest('.two')&&!e.target.closest('.fbar'))rs();}}
  function clF(v){{lF=v;rs();ucb();}}
  function cvF(v){{vF=v;rs();ucb();}}
  function clAll(){{lF='';vF='';$('ls').value='';$('vs').value='';ucb();rs();}}

  function gcf(){{const f=$('df').value,t=$('dt').value;return CD.filter(d=>(!f||d.date>=f)&&(!t||d.date<=t));}}
  function ic(){{
    const ctx=$('ec').getContext('2d');
    ch=new Chart(ctx,{{type:'bar',data:{{labels:[],datasets:[
      {{label:'Closed',data:[],backgroundColor:'#4ade80',stack:'daily',order:2,maxBarThickness:40}},
      {{label:'Opened',data:[],backgroundColor:'#f87171',stack:'daily',order:2,maxBarThickness:40}},
      {{label:'Running Delta',type:'line',data:[],borderColor:'#3B5EFF',borderWidth:2,pointRadius:0,
        pointHoverRadius:4,pointHoverBackgroundColor:'#3B5EFF',pointHoverBorderColor:'#fff',
        pointHoverBorderWidth:1,tension:0,order:1}},
    ]}},options:{{
      responsive:true,maintainAspectRatio:false,
      interaction:{{mode:'index',intersect:false}},
      layout:{{padding:{{top:8,right:24,left:12}}}},
      scales:{{
        x:{{stacked:true,ticks:{{color:'#cbd5e1',font:{{size:10}},maxRotation:40,minRotation:40,
          autoSkip:true,maxTicksLimit:20,callback:function(v,i){{const l=this.chart.data.labels[i];return l?fdl(l):'';}} }},
          grid:{{display:false}},border:{{color:'rgba(255,255,255,0.2)'}}}},
        y:{{stacked:false,ticks:{{color:'#cbd5e1',font:{{size:10}}}},grid:{{color:'rgba(255,255,255,0.05)'}},
          border:{{display:false}},title:{{display:true,text:'Escalation Count',color:'#cbd5e1',font:{{size:11}}}}}},
      }},
      plugins:{{
        legend:{{display:false}},
        annotation:{{annotations:{{z:{{type:'line',yMin:0,yMax:0,borderColor:'rgba(59,94,255,0.35)',borderWidth:1,borderDash:[5,3]}}}}}},
        tooltip:{{backgroundColor:'#0C1428',borderColor:'rgba(255,255,255,0.2)',borderWidth:1,
          titleColor:'#e2e8f0',padding:10,callbacks:{{
            title:items=>fdl(items[0].label),
            label:item=>'  '+item.dataset.label+': '+item.raw,
            labelColor:item=>{{const c={{Closed:'#4ade80',Opened:'#f87171','Running Delta':'#3B5EFF'}}[item.dataset.label]||'#fff';return{{borderColor:c,backgroundColor:c}};}},
          }}}},
      }},
    }}}});
    uc();
  }}
  function uc(){{
    const f=$('df').value,t=$('dt').value;
    $('rb').style.display=((f&&f!=='2026-01-01')||t)?'inline':'none';
    if(!ch)return;
    const d=gcf();
    ch.data.labels=d.map(x=>x.date);
    ch.data.datasets[0].data=d.map(x=>x.closed);
    ch.data.datasets[1].data=d.map(x=>x.opened);
    ch.data.datasets[2].data=d.map(x=>x.runningDelta);
    const mb=Math.max(...d.map(x=>x.opened+x.closed),0);
    const mn=Math.min(...d.map(x=>x.runningDelta),0);
    const mx=Math.max(...d.map(x=>x.runningDelta),0);
    ch.options.scales.y.min=Math.floor(Math.min(0,mn)*1.15)||0;
    ch.options.scales.y.max=Math.ceil(Math.max(mb,mx)*1.15)||10;
    ch.update('active');
    $('ds').textContent=d.length+' day'+(d.length!==1?'s':'')+' shown';
  }}
  function rdf(){{$('df').value='2026-01-01';$('dt').value='';uc();}}

  rht();rpt();
  </script>
</body>
</html>"""


# ── Flask routes ───────────────────────────────────────────────────────────────

@app.route("/")
@app.route("/report")
def report():
    rows, error = _fetch()
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    body = _build_html(rows, error, generated_at)
    return Response(body, content_type="text/html; charset=utf-8",
                    headers={"Cache-Control": "no-store"})


@app.route("/health")
def health():
    return {"status": "ok"}


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port, debug=False)
