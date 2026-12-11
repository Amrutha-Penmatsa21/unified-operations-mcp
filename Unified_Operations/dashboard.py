"""
IO Service Health - AI Operations Dashboard (Streamlit).

Reads ONLY the SQLite store filled by kafka_consumer.py (AppDynamics alerts, ServiceNow incidents, IO orders),
plus Splunk on demand (logs of one order) and the AI (Ollama llama3.2 + RAG + agent with tools - agent.py).
KPIs are recalculated from the current rows on every refresh (never hardcoded); the AI explains them.
The page on screen refreshes every 15 seconds, so the live charts move as new alerts/orders/incidents arrive via Kafka.

Run:  python -m streamlit run dashboard.py
"""
import html
import importlib.util
import io
import json
import os
import re
import subprocess
import threading
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from streamlit.errors import StreamlitAPIException

import agent
import ai_agent
import ai_engine
import analytics
import event_store
import incident_match
import journey
import rag
import rca
import splunk_client
import sop_knowledge
from workflow import registry as wf_registry

IST = timezone(timedelta(hours=5, minutes=30))
# enterprise light theme palette: critical, orange, warning, success, primary, secondary text
RED, ORANGE, AMBER, GREEN, BLUE, GREY = "#DC2626", "#EA580C", "#D97706", "#0F9D8A", "#2563EB", "#667085"
PURPLE, NAVY = "#7C3AED", "#172B4D"
RGB = {RED: "220,38,38", ORANGE: "234,88,12", AMBER: "217,119,6", GREEN: "15,157,138", BLUE: "37,99,235",
       GREY: "102,112,133", PURPLE: "124,58,237", NAVY: "23,43,77"}
STATUS_COLORS = {"ERROR": RED, "SUCCESS": GREEN, "PENDING": AMBER, "PLANNED": BLUE}
PRIORITY_COLORS = {"1 - Critical": RED, "2 - High": ORANGE, "3 - Moderate": AMBER, "4 - Low": BLUE}
SEV_COLORS = {"Critical": RED, "Warning": AMBER, "Info": BLUE}
SOURCE_COLORS = {"AppDynamics": "#2563EB", "ServiceNow": "#0F9D8A", "Splunk": "#D97706", "Logs (local sample)": "#B45309",
                 "IO Orders": "#7C3AED"}
CHART = {"displayModeBar": False}          # no PNG / zoom toolbar on charts
KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
TOPICS = {"appdynamics-alerts", "servicenow-incidents", "io-orders"}
CELL_SELECT = tuple(int(x) for x in st.__version__.split(".")[:2]) >= (1, 50)   # click a cell in a table
ROW_HEIGHT = "row_height" in __import__("inspect").signature(st.dataframe).parameters    # taller table rows
NEW_MINUTES = int(os.getenv("NEW_MINUTES", "10"))   # NEW badge = happened in its source system in the last N min
NEW_CSS = "background-color:#DCFCE7; color:#166534; font-weight:700"
NOSOP_CSS = "background-color:#FEF3C7; color:#92400E; font-weight:700"
ICONS = {   # simple line icons (24x24)
    "pulse": "<polyline points='2 12 6 12 9 4 15 20 18 12 22 12'/>",
    "incident": "<path d='M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z'/><polyline points='14 2 14 8 20 8'/>"
                "<line x1='8' y1='13' x2='16' y2='13'/><line x1='8' y1='17' x2='13' y2='17'/>",
    "alert": "<path d='M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z'/>"
             "<line x1='12' y1='9' x2='12' y2='13'/><line x1='12' y1='17' x2='12.01' y2='17'/>",
    "cart": "<circle cx='9' cy='21' r='1'/><circle cx='20' cy='21' r='1'/>"
            "<path d='M1 1h4l2.68 13.39a2 2 0 0 0 2 1.61h9.72a2 2 0 0 0 2-1.61L23 6H6'/>",
    "clock": "<circle cx='12' cy='12' r='10'/><polyline points='12 6 12 12 16 14'/>",
    "check": "<circle cx='12' cy='12' r='10'/><polyline points='8 12.5 11 15.5 16 9.5'/>",
    "x": "<circle cx='12' cy='12' r='10'/><line x1='15' y1='9' x2='9' y2='15'/><line x1='9' y1='9' x2='15' y2='15'/>",
    "list": "<line x1='8' y1='6' x2='21' y2='6'/><line x1='8' y1='12' x2='21' y2='12'/><line x1='8' y1='18' x2='21' y2='18'/>"
            "<line x1='3' y1='6' x2='3.01' y2='6'/><line x1='3' y1='12' x2='3.01' y2='12'/><line x1='3' y1='18' x2='3.01' y2='18'/>",
    "percent": "<line x1='19' y1='5' x2='5' y2='19'/><circle cx='6.5' cy='6.5' r='2.5'/><circle cx='17.5' cy='17.5' r='2.5'/>",
    "layers": "<polygon points='12 2 2 7 12 12 22 7 12 2'/><polyline points='2 17 12 22 22 17'/><polyline points='2 12 12 17 22 12'/>",
    "user": "<path d='M20 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2'/><circle cx='12' cy='7' r='4'/>",
    "loader": "<path d='M21 12a9 9 0 1 1-6.22-8.56'/><polyline points='21 3 21 9 15 9'/>",
    "bell": "<path d='M18 8A6 6 0 0 0 6 8c0 7-3 9-3 9h18s-3-2-3-9'/><path d='M13.73 21a2 2 0 0 1-3.46 0'/>",
}

st.set_page_config(page_title="IO Service Health - AI Operations", layout="wide")
st.markdown("""
<style>
/* ---- IO Service Health - enterprise light theme (visual only). Palette: background #F5F7FB, cards #FFFFFF,
   sidebar #172B4D, primary #2563EB, success #0F9D8A, warning #D97706, critical #DC2626, text #172B4D,
   secondary text #667085, borders #E4E7EC ---- */
:root {--bg:#F5F7FB; --card:#FFFFFF; --navy:#172B4D; --blue:#2563EB; --ok:#0F9D8A; --warn:#D97706; --crit:#DC2626;
       --ink:#172B4D; --ink2:#344054; --muted:#667085; --line:#E4E7EC; --line2:#EEF2F6;
       --shadow:0 1px 2px rgba(16,24,40,.05), 0 1px 3px rgba(16,24,40,.06);}
.stApp, [data-testid="stAppViewContainer"], [data-testid="stMain"] {background:var(--bg);}
[data-testid="stHeader"] {background:transparent;}
.block-container {padding-top: 1.4rem; max-width: 1500px;}
.page-title {font-size:22px; font-weight:700; color:var(--ink); margin:2px 0 14px; letter-spacing:-.01em;}
.page-title span {display:block; font-size:13px; font-weight:500; color:var(--muted); margin-top:2px; letter-spacing:0;}
.hdr {background:var(--card); border:1px solid var(--line); border-radius:12px; box-shadow:var(--shadow);
      padding:16px 22px; margin-bottom:16px; display:flex; justify-content:space-between; align-items:center;
      gap:16px; flex-wrap:wrap; border-left:4px solid var(--blue);}
.hdr h1 {font-size:21px; margin:0; color:var(--ink); font-weight:700; padding:0;}
.hdr p {margin:3px 0 0; font-size:12.5px; color:var(--muted);}
.live {font-size:12.5px; color:var(--ok); font-weight:600; white-space:nowrap;}
.dot {display:inline-block; width:9px; height:9px; border-radius:50%; background:var(--ok); margin-right:6px;}
.up {color:var(--ok);} .down {color:var(--crit);} .flat {color:var(--muted);}
.stat {background:var(--card); border:1px solid var(--line); border-left:4px solid var(--c); border-radius:10px;
       box-shadow:var(--shadow); padding:10px 14px; height:76px;}
.stat .l {font-size:11px; color:var(--muted); text-transform:uppercase; letter-spacing:.05em; white-space:nowrap;
          overflow:hidden; text-overflow:ellipsis; font-weight:600;}
.stat .v {font-size:26px; font-weight:700; color:var(--ink);}
.sec {font-size:15px; font-weight:700; color:var(--ink); margin:0 0 10px;}
.alert-row {display:flex; gap:10px; align-items:flex-start; padding:9px 0; border-bottom:1px solid var(--line2); font-size:13px;}
.alert-row:last-child {border-bottom:none;}
.sev {width:9px; height:9px; border-radius:2px; margin-top:5px; flex:none;}
.alert-t {color:var(--ink);} .alert-s {color:var(--muted); font-size:11.5px;}
.tag {display:inline-block; padding:1px 8px; border-radius:10px; color:#fff; font-size:11px; font-weight:600;}
table.svc {width:100%; border-collapse:collapse; font-size:13px;}
table.svc th {text-align:left; color:var(--muted); font-weight:600; font-size:11px; text-transform:uppercase;
              padding:8px 6px; border-bottom:1px solid var(--line); background:#F8FAFC;}
table.svc td {padding:9px 6px; border-bottom:1px solid var(--line2); color:var(--ink);}
.hd {display:inline-block; width:9px; height:9px; border-radius:50%; margin-right:6px;}
.yes {background:#FEE2E2; color:#B91C1C; border-radius:6px; padding:1px 8px; font-size:11px; font-weight:700;}
.no {color:var(--muted); font-size:12px;}
.src {display:inline-block; min-width:96px; padding:2px 8px; border-radius:6px; font-size:11px; font-weight:700;
      color:#fff; margin-right:8px; text-align:center;}
.ev {padding:7px 0; font-size:13px; color:var(--ink2); border-bottom:1px solid var(--line2);}
.ev:last-child {border-bottom:none;}
.rc {font-size:14px; color:var(--ink); line-height:1.5; margin:4px 0 8px;}
.act {display:flex; gap:12px; padding:10px 0; border-bottom:1px solid var(--line2);}
.act:last-child {border-bottom:none;}
.num {width:28px; height:28px; border-radius:50%; flex:none; display:flex; align-items:center; justify-content:center;
      font-weight:700; color:#fff;}
.act .a {font-size:13px; font-weight:600; color:var(--ink);} .act .d {font-size:12px; color:var(--muted);}
.pr {font-size:10px; font-weight:700; padding:1px 7px; border-radius:6px; margin-left:6px;}
.iss {display:flex; gap:12px; padding:10px 0; border-bottom:1px solid var(--line2);}
.iss:last-child {border-bottom:none;} .iss .a {font-size:13px; font-weight:600; color:var(--ink); margin-bottom:2px;}
.for {font-size:11.5px; color:var(--muted); margin-bottom:2px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis;}
.kid {font-size:10px; font-weight:700; padding:1px 7px; border-radius:6px; margin-left:6px; background:#EFF4FF;
      color:#1D4ED8;}
.who {font-size:10px; color:var(--muted); margin-left:8px; border:1px solid var(--line); border-radius:6px; padding:0 5px;}
details.steps {font-size:12px; color:var(--ink2); margin-top:4px;}
details.steps summary {cursor:pointer; color:var(--blue);} details.steps ol {margin:4px 0 0 18px; padding:0;}
.hr {display:flex; justify-content:space-between; gap:10px; padding:8px 0; border-bottom:1px solid var(--line2);
     font-size:13px;}
.hr:last-child {border-bottom:none;} .hr .k {color:var(--muted);} .hr .v {color:var(--ink); text-align:right;}
.ds {display:flex; align-items:center; gap:8px; padding:4px 0; font-size:13px; color:var(--ink);}
.ds .m {font-size:11px; color:var(--muted); margin-left:auto; text-align:right;}
.muted {color:var(--muted); font-size:12px;}
.newb {display:inline-block; padding:0 7px; border-radius:6px; background:#DCFCE7; color:#166534; font-size:10px;
       font-weight:700; margin-left:8px; letter-spacing:.04em;}
/* Latest live events: Event Time (IST) | Source | Event Details */
.le-srcs {color:var(--blue); font-weight:700;}
.le-t {border:1px solid var(--line); border-radius:12px; overflow:hidden; margin-top:6px;}
.le {display:grid; grid-template-columns:142px 112px minmax(0,1fr); gap:14px; align-items:center;
     padding:10px 16px; border-bottom:1px solid var(--line2); font-size:13.5px; color:var(--ink2); background:#fff;}
.le:last-child {border-bottom:none;}
.le-h {background:#F8FAFC; color:var(--muted); font-size:12.5px; font-weight:600; padding:11px 16px;
       border-bottom:1px solid var(--line);}
.le .tm {color:var(--ink); font-weight:700; font-variant-numeric:tabular-nums; white-space:nowrap;}
.le .src {justify-self:start; margin-right:0;}
.le .le-w {min-width:0; overflow-wrap:anywhere;}
.le .newb {margin-left:8px;}
.le .le-d {justify-self:end; text-align:right;}
.le-dv {display:inline-block; background:#EFF4FF; color:#1D4ED8; border-radius:8px; padding:2px 10px; font-size:12.5px;
        font-weight:700; font-variant-numeric:tabular-nums; white-space:nowrap;}
.le-na {color:#98A2B3; font-weight:600; padding:0 10px; cursor:help;}
.le .le-r {font-weight:500; color:var(--ink2);}
.le-rs {display:inline-block; background:#FFFAEB; color:#B54708; border:1px solid #FEDF89; border-radius:8px;
        padding:1px 9px; font-size:12px; font-weight:700; white-space:nowrap; cursor:help;}
.le-note {background:#F8FAFC; border-radius:10px; padding:9px 14px; margin-top:10px; font-size:12px; color:var(--muted);}
.le-note b {color:var(--ink2);}
@media (max-width: 1100px) {.le {grid-template-columns:132px 104px minmax(0,1fr); gap:10px;}}
@media (max-width: 900px) {.le {grid-template-columns:1fr 1fr; gap:6px;} .le .le-w {grid-column:1 / -1;}
  .le-h {display:none;} .le .le-d {justify-self:start;}}
/* smaller screens: KPI cards and columns wrap instead of getting squeezed */
@media (max-width: 1280px) {
  [data-testid="stMain"] [data-testid="stHorizontalBlock"] {flex-wrap:wrap;}
  [data-testid="stMain"] [data-testid="stHorizontalBlock"] > [data-testid="stColumn"] {min-width:190px;}
  /* Overview KPI cards: 3 + 2 of the SAME width instead of 4 + one stretched card */
  [data-testid="stMain"] [data-testid="stHorizontalBlock"]:has([class*="st-key-kpi_"]) > [data-testid="stColumn"]
      {flex:0 0 calc(33.333% - 1rem) !important; min-width:0 !important;}
}
.hdr .rt {font-size:11.5px; color:var(--muted); margin-top:3px; text-align:right;}
[data-testid="stVerticalBlockBorderWrapper"] {background:var(--card); border-color:var(--line) !important;
    border-radius:12px; box-shadow:var(--shadow);}
/* sidebar: the only navigation - dark navy */
[data-testid="stSidebar"] {background:var(--navy) !important;}
[data-testid="stSidebar"] > div {background:var(--navy);}
[data-testid="stSidebar"], [data-testid="stSidebar"] p, [data-testid="stSidebar"] span, [data-testid="stSidebar"] label,
[data-testid="stSidebar"] .ds {color:#E6ECF5;}
[data-testid="stSidebar"] .sec {color:#FFFFFF;}
[data-testid="stSidebar"] .muted, [data-testid="stSidebar"] .ds .m,
[data-testid="stSidebar"] [data-testid="stCaptionContainer"], [data-testid="stSidebar"] [data-testid="stCaptionContainer"] p
    {color:#A9B8CF !important;}
[data-testid="stSidebar"] hr {border-color:rgba(255,255,255,.12);}
[data-testid="stSidebar"] button[kind="secondary"] {background:transparent; border:1px solid rgba(255,255,255,.14);
    color:#E6ECF5; border-radius:10px; justify-content:flex-start; padding-left:16px;}
[data-testid="stSidebar"] button[kind="secondary"]:hover {background:rgba(255,255,255,.08); border-color:rgba(255,255,255,.28);
    color:#FFFFFF;}
[data-testid="stSidebar"] button[kind="secondary"] p, [data-testid="stSidebar"] button[kind="secondary"] span {color:inherit;}
[data-testid="stSidebar"] button[kind="primary"] {background:var(--blue); border:1px solid var(--blue); color:#fff;
    border-radius:10px; justify-content:flex-start; padding-left:16px;}
[data-testid="stSidebar"] [data-testid="stCollapseSidebarButton"] svg, [data-testid="stSidebarCollapseButton"] svg {color:#E6ECF5;}
/* tables */
[data-testid="stDataFrame"] {border:1px solid var(--line); border-radius:12px; overflow:hidden; box-shadow:var(--shadow);
    background:var(--card);}
/* ---- shared components ---- */
/* ---- KPI cards: solid colour (Option A) ---- */
.kpi {position:relative; border-radius:14px; padding:18px 18px 16px; min-height:142px; height:100%; color:#fff;
      background:linear-gradient(135deg, rgb(var(--rgb)) 0%, color-mix(in srgb, rgb(var(--rgb)) 80%, white) 100%);
      box-shadow:0 10px 22px -12px rgba(var(--rgb),.75), 0 1px 2px rgba(16,24,40,.06); overflow:hidden;}
.kpi .ic {position:absolute; right:16px; top:16px; width:38px; height:38px; border-radius:10px;
          background:rgba(255,255,255,.2); display:flex; align-items:center; justify-content:center;}
.kpi svg {width:21px; height:21px; stroke:#fff; fill:none; stroke-width:2; stroke-linecap:round; stroke-linejoin:round;}
.kpi .t {font-size:13.5px; font-weight:600; color:rgba(255,255,255,.96); padding-right:50px; line-height:1.3;}
.kpi .v {font-size:34px; font-weight:700; color:#fff; line-height:1.1; margin:8px 0 6px; letter-spacing:-.01em;
         font-variant-numeric:tabular-nums;}
.kpi .s {font-size:12.5px; color:rgba(255,255,255,.88); line-height:1.4;}
.kpi .up, .kpi .down, .kpi .flat {color:#fff; font-weight:700;}
.kgrid-w {container-type:inline-size; margin-bottom:14px;}
.kgrid {display:grid; gap:16px; grid-template-columns:repeat(var(--n, 6), minmax(0, 1fr));}
.kgrid.n6 {--n:6;} .kgrid.n5 {--n:5;} .kgrid.n4 {--n:4;} .kgrid.n3 {--n:3;}
@container (max-width: 1080px) {.kgrid.n6 {--n:3;}}
@container (max-width: 900px) {.kgrid.n5, .kgrid.n4 {--n:3;}}
@container (max-width: 560px) {.kgrid {--n:2 !important;}}
/* Overview: the 'View … ›' link under each card */
[data-testid="stColumn"]:has([class*="st-key-kpi_"]) .kpi {min-height:178px;}
div[class*="st-key-kpi_"] button {margin-top:2px; background:#fff; border:1px solid var(--line); color:var(--blue);
      font-size:12.5px; font-weight:600; min-height:34px; padding:2px; border-radius:10px;}
div[class*="st-key-kpi_"] button:hover {background:#EFF4FF; color:#1D4ED8; border-color:#BFD3FB;}
[data-testid="stColumn"]:has([class*="st-key-kpi_"]) .kpi {transition:transform .15s ease, box-shadow .15s ease;}
[data-testid="stColumn"]:has([class*="st-key-kpi_"]):hover .kpi {transform:translateY(-2px);}
/* ---- premium tables ---- */
[class*="st-key-ptblc_"] {background:#fff; border:1px solid var(--line); border-radius:14px; gap:0 !important;
    box-shadow:0 1px 3px rgba(16,24,40,.06), 0 8px 24px -16px rgba(16,24,40,.18); overflow:hidden;}
[class*="st-key-ptbls_"] {gap:0 !important; overflow-x:auto;}
[class*="st-key-ptblh_"], [class*="st-key-ptblr_"], [class*="st-key-ptblf_"] {gap:0 !important;}
.pt-title {font-size:16px; font-weight:700; color:var(--ink); padding:16px 18px 12px;}
.pt-title span {font-size:12.5px; font-weight:500; color:var(--muted); margin-left:10px;}
[class*="st-key-ptblh_"] {display:grid !important; background:#F8FAFC; border-top:1px solid var(--line2);
    border-bottom:1px solid var(--line);}
[class*="st-key-ptblh_"] > div {width:auto !important; min-width:0;}
[class*="st-key-ptblh_"] button {background:transparent !important; border:none !important; box-shadow:none !important;
    justify-content:flex-start; padding:12px 16px; min-height:46px; border-radius:0; color:var(--muted);}
[class*="st-key-ptblh_"] button > div, [class*="st-key-ptblh_"] button [data-testid="stMarkdownContainer"]
    {justify-content:flex-start; text-align:left; width:100%;}
[class*="st-key-ptblh_"] button p {text-align:left; font-size:12.5px; font-weight:600; white-space:nowrap; letter-spacing:.01em;}
[class*="st-key-ptblh_"] button:hover {color:var(--blue) !important;}
.pt-row {display:grid; align-items:center; min-height:56px; font-size:13.5px; color:var(--ink2);}
.pt-row > div {padding:7px 16px; min-width:0; overflow:hidden; line-height:1.35;}
[class*="st-key-ptbl"] [data-testid="stMarkdownContainer"] {margin-bottom:0 !important;}
[class*="st-key-ptblr_"] {position:relative; background:#fff; border-bottom:1px solid var(--line2);
    transition:background .12s ease;}
[class*="st-key-ptblr_"]:hover {background:#F5F8FF;}
[class*="st-key-ptblr_"] [data-testid="stElementContainer"]:has(.stButton) {position:absolute; inset:0; z-index:2;
    margin:0; width:100% !important; height:100%;}
[class*="st-key-ptblr_"] .stButton, [class*="st-key-ptblr_"] .stButton > div,
[class*="st-key-ptblr_"] .stButton button {width:100%; height:100%; background:transparent !important; border:none !important;
    box-shadow:none !important; min-height:0; border-radius:0; cursor:pointer;}
[class*="st-key-ptblr_"] .stButton button p {color:transparent !important; font-size:1px;}
[class*="st-key-ptblr_"] .stButton button:focus-visible {outline:2px solid var(--blue); outline-offset:-2px;}
.pt-main {display:block; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; color:var(--ink);}
.pt-sub {display:block; color:#98A2B3; font-size:12px; margin-top:3px; white-space:nowrap; overflow:hidden;
         text-overflow:ellipsis;}
.pt-id {color:var(--blue); font-weight:700; font-family:ui-monospace, SFMono-Regular, Consolas, monospace; font-size:13px;}
.pt-ell {display:-webkit-box; -webkit-box-orient:vertical; overflow:hidden; overflow-wrap:anywhere;}
.pt-link {color:#4F46E5; text-decoration:underline; text-underline-offset:3px; text-decoration-color:#C7D2FE;}
.pt-mute {color:#98A2B3;}
.pt-chev {color:#98A2B3; font-size:20px; text-align:center; padding:0 !important;}
.pt-empty {padding:34px 16px; text-align:center; color:var(--muted); font-size:13.5px;}
.pt-new {display:inline-block; margin-left:6px; padding:0 6px; border-radius:5px; background:#DCFCE7; color:#166534;
         font-size:10px; font-weight:700; letter-spacing:.04em; vertical-align:1px;}
.pt-sev {font-weight:700; white-space:nowrap;} .pt-sev:before {content:"●"; margin-right:6px;}
.pt-av {display:inline-flex; width:28px; height:28px; border-radius:50%; background:#EFF4FF; color:var(--blue);
        font-size:11px; font-weight:700; align-items:center; justify-content:center; margin-right:8px; flex:none;}
.pt-who {display:flex; align-items:center; white-space:nowrap; overflow:hidden; text-overflow:ellipsis;}
.pill {display:inline-flex; align-items:center; gap:6px; font-size:12px; font-weight:600; border-radius:999px;
       padding:3px 10px; white-space:nowrap; color:color-mix(in srgb, rgb(var(--rgb)) 82%, black);
       background:rgba(var(--rgb),.08); border:1px solid rgba(var(--rgb),.28);}
.pill:before {content:""; width:6px; height:6px; border-radius:50%; background:rgb(var(--rgb));}
.pill.solid {background:rgb(var(--rgb)); color:#fff; border-color:rgb(var(--rgb));}
.pill.solid:before {background:#fff;}
.pill.tag {border-radius:6px;} .pill.tag:before {display:none;}
[class*="st-key-ptblf_"] {flex-direction:row !important; flex-wrap:wrap; align-items:center; gap:6px !important;
    padding:10px 16px; border-top:1px solid var(--line2); background:#fff;}
[class*="st-key-ptblf_"] > div {width:auto !important; flex:0 0 auto;}
[class*="st-key-ptblf_"] > div:first-child {flex:1 1 260px;}
.pt-count {font-size:13px; color:var(--muted);} .pt-count b {color:var(--ink2);}
[class*="st-key-ptblf_"] button {min-height:32px; height:32px; min-width:34px; padding:0 10px; border-radius:8px;
    font-size:13px;}
[class*="st-key-ptblf_"] button[kind="secondary"] {background:#fff; border-color:transparent;}
[class*="st-key-ptblf_"] button[kind="secondary"]:hover {border-color:var(--line);}
[class*="st-key-ptblf_"] [data-testid="stSelectbox"] {width:84px;}
.agh-hint {background:#fff; border:1px dashed var(--line); border-radius:12px; padding:22px 18px; text-align:center;
    color:var(--muted); font-size:13.5px; margin-top:4px;}
.st-key-aghpg {flex-direction:row !important; flex-wrap:wrap; align-items:center; gap:6px !important; margin-top:4px;}
.st-key-aghpg > div {width:auto !important; flex:0 0 auto;}
.st-key-aghpg > div:first-child {flex:1 1 260px;}
.st-key-aghpg button {min-height:32px; height:32px; min-width:34px; padding:0 10px; border-radius:8px; font-size:13px;}
.st-key-aghpg button[kind="secondary"] {background:#fff;}
.ins-run {display:flex; align-items:center; gap:10px; background:#EFF4FF; color:#1D4ED8; border-radius:10px;
    padding:10px 14px; font-size:13px; margin:6px 0 10px;}
.ins-run .dot {width:8px; height:8px; border-radius:50%; background:var(--blue); flex:none;
    animation:ins-pulse 1.4s ease-in-out infinite;}
@keyframes ins-pulse {0%, 100% {opacity:1;} 50% {opacity:.3;}}
.ins-err {background:#FFFAEB; color:#B54708; border:1px solid #FEDF89; border-radius:10px; padding:10px 14px;
    font-size:13px; margin:6px 0 10px;}
.ins-chg {background:#F8FAFC; color:var(--muted); border-radius:10px; padding:8px 12px; font-size:12.5px; margin-bottom:6px;}
.ins-rc {font-size:15.5px; font-weight:600; color:var(--ink); line-height:1.55; margin:6px 0 12px;}
.ins-kv {font-size:13.5px; color:var(--ink2); margin:0 0 8px; line-height:1.5;}
.ins-kv span {display:block; font-size:12px; font-weight:600; color:var(--muted); text-transform:uppercase;
    letter-spacing:.04em; margin-bottom:2px;}
.ins-sub {font-size:12.5px; font-weight:500; color:var(--muted); margin-left:8px;}
.ins-sev {font-size:11px; font-weight:700; margin-left:10px; letter-spacing:.03em;}
/* AI Insights page */
.ih-chips {display:flex; flex-wrap:wrap; gap:8px;}
.ih-chip {display:inline-flex; align-items:center; gap:8px; background:#fff; border:1px solid var(--line);
    border-radius:999px; padding:5px 12px; font-size:12.5px; color:var(--ink2); font-weight:600;}
.ih-chip .hd, .ih-ds .hd {width:8px; height:8px; border-radius:50%; display:inline-block; flex:none;}
.ih-stale {background:#FEF3F2; border:1px solid #FECDCA; color:#B42318; border-radius:12px; padding:11px 14px;
    font-size:13.5px; margin:10px 0 4px;}
.ih-quiet {background:#F8FAFC; color:var(--muted); border-radius:10px; padding:8px 12px; font-size:12.5px; margin:4px 0 10px;}
.ik-grid {display:grid; grid-template-columns:repeat(4, minmax(0,1fr)); gap:16px; margin:14px 0 6px;}
@media (max-width: 1440px) {.ik-grid {grid-template-columns:repeat(2, minmax(0,1fr));}}
.ik {display:flex; gap:14px; align-items:flex-start; border-radius:14px; padding:16px 18px;
    background:rgba(var(--rgb),.05); border:1px solid rgba(var(--rgb),.22);}
.ik .ic {width:40px; height:40px; border-radius:50%; background:rgba(var(--rgb),.12); display:flex;
    align-items:center; justify-content:center; flex:none;}
.ik .ic svg {width:21px; height:21px; stroke:rgb(var(--rgb)); fill:none; stroke-width:2; stroke-linecap:round;
    stroke-linejoin:round;}
.ik .t {font-size:13.5px; font-weight:600; color:var(--ink);}
.ik .v {font-size:30px; font-weight:700; color:var(--ink); line-height:1.15; margin:4px 0 2px;
    font-variant-numeric:tabular-nums;}
.ik .s {font-size:12.5px; color:var(--muted);}
.ih-h {font-size:17px; font-weight:700; color:var(--ink); margin-bottom:6px;}
.ih-h span {font-size:12.5px; font-weight:500; color:var(--muted); margin-left:8px;}
.st-key-ki_box {gap:0 !important;}
[class*="st-key-kin_"] {position:relative; gap:0 !important; border-bottom:1px solid var(--line2);}
[class*="st-key-kin_"]:last-child {border-bottom:none;}
[class*="st-key-kin_"]:hover {background:#F8FBFF;}
[class*="st-key-kin_"] [data-testid="stElementContainer"]:has(.stButton) {position:absolute; inset:0; z-index:2;
    margin:0; width:100% !important; height:100%;}
[class*="st-key-kin_"] .stButton, [class*="st-key-kin_"] .stButton > div {width:100% !important; height:100%;}
[class*="st-key-kin_"] .stButton button {width:100%; height:100%; background:transparent !important;
    border:none !important; box-shadow:none !important; min-height:0;}
[class*="st-key-kin_"] .stButton button p {color:transparent !important; font-size:1px;}
[class*="st-key-kin_"] [data-testid="stMarkdownContainer"] {margin-bottom:0 !important;}
.kin {display:flex; align-items:flex-start; gap:12px; padding:12px 4px;}
.kin .kd {width:10px; height:10px; border-radius:50%; margin-top:6px; flex:none;}
.kin .kt {font-size:14.5px; font-weight:600; color:var(--ink);}
.kin .kx {font-size:13px; color:var(--ink2); margin-top:2px; line-height:1.45;}
.kin .kc {margin-left:auto; color:#98A2B3; font-size:20px; padding-left:10px;}
.ti {display:flex; gap:12px; padding:12px 0; border-bottom:1px solid var(--line2);}
.ti:last-child {border-bottom:none;}
.ti .num {width:26px; height:26px; border-radius:50%; color:#fff; font-size:12.5px; font-weight:700; display:flex;
    align-items:center; justify-content:center; flex:none;}
.ti .tt {font-size:14px; font-weight:600; color:var(--ink); display:flex; flex-wrap:wrap; align-items:center; gap:8px;}
.ti .tb {font-size:12.5px; color:var(--ink2); margin-top:4px; line-height:1.45;}
.ti .ts {display:inline-block; font-size:10.5px; font-weight:700; color:var(--muted); background:#F2F4F7;
    border-radius:5px; padding:0 6px; margin-right:6px;}
.ih-ds {padding:6px 0; border-bottom:1px solid var(--line2);} .ih-ds:last-of-type {border-bottom:none;}
/* Overview: Service status + Open incidents (display-only tables, one style) */
.ovt-wrap {overflow-x:auto; border:1px solid var(--line); border-radius:10px; margin-top:2px;}
table.ovt {width:100%; border-collapse:separate; border-spacing:0; font-size:13.5px; border:none; margin:0;
    table-layout:auto;}
table.ovt th, table.ovt td {border-left:none; border-right:none; border-top:none;}
.ovt th {background:#F8FAFC; color:var(--muted); font-size:12px; font-weight:600; text-align:left; padding:10px 12px;
    border-bottom:1px solid var(--line); white-space:nowrap;}
.ovt td {padding:10px 12px; border-bottom:1px solid var(--line2); vertical-align:middle; color:var(--ink2);
    background:#fff;}
.ovt tr:last-child td {border-bottom:none;}
@media (max-width:1440px) {.ovt th, .ovt td {padding:9px 8px;} table.ovt {font-size:13px;}}
.ovt .n {text-align:right; font-variant-numeric:tabular-nums;}
.ovt .nw {white-space:nowrap;}
.ovt .sub {display:block; color:#98A2B3; font-size:11.5px; margin-top:2px; overflow-wrap:anywhere;}
.ovt .dot {display:inline-block; width:8px; height:8px; border-radius:50%; margin-right:7px; background:var(--muted);}
.ovt .inc {font-family:ui-monospace, SFMono-Regular, Consolas, monospace; color:var(--ink);}
.ovt .el {max-width:0; width:100%; white-space:nowrap; overflow:hidden; text-overflow:ellipsis;}
.st-key-ov_inc_all button {background:transparent !important; border:none !important; box-shadow:none !important;
    color:var(--blue) !important; padding:6px 0 0; min-height:0; justify-content:flex-start;}
.st-key-ov_inc_all button p {font-weight:600; font-size:13px;}
.tb-title {font-size:16px; font-weight:700; color:var(--ink); padding-bottom:6px;}
.tb-title span {display:block; font-size:12.5px; font-weight:500; color:var(--muted); margin-top:2px;}
/* drill-down sections: separate card under the table */
.dd-h {font-size:17px; font-weight:700; color:var(--ink); margin:26px 0 4px; display:flex; align-items:center; gap:10px;}
.dd-h:before {content:""; width:4px; height:20px; border-radius:2px; background:var(--blue);}
.dd-s {font-size:12.5px; color:var(--muted); margin:0 0 10px 14px;}
.kv {display:grid; grid-template-columns:repeat(auto-fill, minmax(220px, 1fr)); gap:10px 18px; margin:6px 0 12px;}
.kv div {font-size:13.5px; color:var(--ink);} .kv > div > span:first-child {display:block; font-size:12px; color:var(--muted); margin-bottom:2px;}
.sec-h {font-size:16px; font-weight:700; color:var(--ink); margin:20px 0 10px;}
.sec-h span {font-size:12.5px; font-weight:500; color:var(--muted); margin-left:10px;}
[data-testid="stMain"] [data-testid="stWidgetLabel"] p {font-size:13px; font-weight:600; color:var(--ink2);}
[data-testid="stMain"] [data-baseweb="select"] > div, [data-testid="stMain"] [data-baseweb="input"],
[data-testid="stMain"] [data-baseweb="base-input"] {border-radius:10px; border-color:var(--line); background:#fff;}
[data-testid="stMain"] [data-baseweb="select"] > div:focus-within, [data-testid="stMain"] [data-baseweb="input"]:focus-within
    {border-color:var(--blue); box-shadow:0 0 0 3px rgba(37,99,235,.12);}
[data-testid="stMain"] [data-baseweb="tag"] {background:#EFF4FF; border-radius:6px;}
[data-testid="stMain"] [data-baseweb="tag"] span {color:#1D4ED8;}
[data-testid="stMain"] button[kind="secondary"] {border-radius:10px; border-color:var(--line);}
[data-testid="stMain"] button[kind="secondary"]:hover {border-color:#BFD3FB; color:var(--blue);}
[data-testid="stExpander"] details {border-radius:12px; border-color:var(--line); background:#fff;}
/* AppDynamics: one card per tier */
.tier-grid {display:grid; grid-template-columns:repeat(auto-fill,minmax(280px,1fr)); gap:16px; margin-bottom:16px;}
.tier {background:#fff; border:1px solid var(--line); border-top:4px solid var(--c); border-radius:14px;
       padding:16px 18px; box-shadow:0 1px 3px rgba(16,24,40,.06), 0 8px 20px -14px rgba(16,24,40,.2); min-width:0;}
.tier-top {display:flex; justify-content:space-between; align-items:center; gap:8px;}
.tier-n {font-weight:700; color:var(--ink); font-size:15.5px; overflow-wrap:anywhere; display:flex; align-items:center; gap:10px;}
.tier-i {width:34px; height:34px; border-radius:10px; flex:none; background:color-mix(in srgb, var(--c) 12%, white);
    display:flex; align-items:center; justify-content:center;}
.tier-i svg {width:19px; height:19px; stroke:var(--c); fill:none; stroke-width:2; stroke-linecap:round; stroke-linejoin:round;}
.tier-b {display:inline-flex; align-items:center; gap:6px; font-size:11px; font-weight:700; letter-spacing:.05em; color:var(--c); white-space:nowrap;
         background:color-mix(in srgb, var(--c) 10%, white); border:1px solid color-mix(in srgb, var(--c) 35%, white);
         padding:1px 8px; border-radius:999px;}
.tier-b:before {content:""; width:7px; height:7px; border-radius:50%; background:var(--c);}
.tier-a {font-size:12.5px; color:var(--muted); margin:6px 0 14px 44px; overflow-wrap:anywhere;}
.tier-m {display:grid; grid-template-columns:repeat(3,1fr); gap:6px; border-top:1px solid var(--line2); padding-top:8px;}
.tier-m {padding-top:12px;} .tier-m div {font-size:12px; color:var(--muted); line-height:1.3;}
.tier-m b {display:block; font-size:24px; color:var(--ink); margin-bottom:2px;}
/* AI Agent: investigation history */
.agh {background:#fff; border:1px solid var(--line); border-radius:12px; padding:12px 18px; margin-bottom:10px;
      box-shadow:var(--shadow);}
.agh-top {display:flex; align-items:center; gap:14px; flex-wrap:wrap; margin-bottom:8px;}
.agh-top b {color:var(--blue); font-size:14px;} .agh-top span {font-size:12.5px; color:var(--muted);}
.agh-top em {margin-left:auto; font-style:normal;}
.agh-l {display:grid; grid-template-columns:24px 1fr; align-items:center; gap:6px; font-size:13.5px; color:var(--ink2);
        padding:2px 0;}
/* AI Assistant */
.st-key-aiside {background:#F8FAFC; border:1px solid var(--line); border-radius:14px; padding:16px 14px; min-height:72vh;}
.ai-brand {display:flex; gap:10px; align-items:center; margin-bottom:8px;}
.ai-logo {width:38px; height:38px; border-radius:10px; background:var(--navy); display:flex; align-items:center;
          justify-content:center; flex:none;}
.ai-logo svg {width:20px; height:20px; fill:#60A5FA;}
.ai-brand b {display:block; color:var(--ink); font-size:15px;} .ai-brand span {font-size:12px; color:var(--muted);}
.ai-recent {font-size:11.5px; font-weight:700; color:var(--muted); text-transform:uppercase; letter-spacing:.07em;
            margin:14px 0 2px;}
.ai-group {font-size:12px; color:var(--muted); margin:6px 0 0; font-weight:600;}
.ai-none {font-size:12.5px; color:var(--muted);}
.st-key-aiside [class*="st-key-aiconv"] button {background:transparent; border:1px solid transparent; justify-content:flex-start;
    color:var(--ink2); padding:6px 10px; min-height:34px; border-radius:8px;}
.st-key-aiside [class*="st-key-aiconv"] button p {white-space:nowrap; overflow:hidden; text-overflow:ellipsis; text-align:left;}
.st-key-aiside [class*="st-key-aiconv_"] button:hover {background:#EEF2F6; color:var(--ink);}
.st-key-aiside [class*="st-key-aiconvon_"] button {background:#E8EFFE; color:#1D4ED8; font-weight:600;}
.st-key-aimain {background:#fff; border:1px solid var(--line); border-radius:14px; padding:16px 24px 20px;
                min-height:72vh; box-shadow:var(--shadow);}
.ai-head {display:flex; align-items:baseline; gap:12px; padding-bottom:12px; border-bottom:1px solid var(--line2);
          margin-bottom:6px; flex-wrap:wrap;}
.ai-head b {font-size:16px; color:var(--ink);} .ai-head span {font-size:12.5px; color:var(--muted);}
.ai-welcome {text-align:center; padding:52px 0 24px;}
.ai-welcome h2 {font-size:30px; font-weight:700; color:var(--ink); margin:0; padding:0;}
.ai-welcome p {color:var(--muted); font-size:15px; margin:6px 0 0;}
[class*="st-key-aicard_"] {position:relative; background:#fff; border:1px solid var(--line); border-radius:14px;
    padding:14px 16px; min-height:142px; transition:border-color .15s ease, box-shadow .15s ease, background .15s ease;}
[class*="st-key-aicard_"]:hover {border-color:#BFD3FB; box-shadow:0 6px 16px rgba(16,24,40,.08); background:#FAFCFF;}
.ai-card b {display:block; color:var(--ink); font-size:14.5px; margin:0 0 4px;}
.ai-card.sug b {margin-top:38px;}
.ai-card span {display:block; color:var(--muted); font-size:12.5px; line-height:1.4;}
.ai-card em {display:block; font-style:normal; color:var(--blue); font-size:12px; margin-top:8px;}
[class*="st-key-aicard_"] [data-testid="stElementContainer"]:has(.stButton) {position:absolute; inset:0; z-index:2;
    margin:0; width:100% !important;}
[class*="st-key-aicard_"] .stButton, [class*="st-key-aicard_"] .stButton > div {width:100%; height:100%;}
[class*="st-key-aicard_"] .stButton button {width:100%; height:100%; background:transparent; border:none; box-shadow:none;
    justify-content:flex-start; align-items:flex-start; padding:14px 16px; border-radius:14px;}
[class*="st-key-aicard_"] .stButton button p {color:transparent;}
[class*="st-key-aicard_"] .stButton button span[data-testid="stIconMaterial"] {color:var(--blue); background:#EFF4FF;
    border-radius:8px; padding:5px; font-size:20px;}
.st-key-aimain [data-testid="stChatInput"] {border-radius:16px; border:1px solid var(--line); background:#fff;
    box-shadow:0 2px 8px rgba(16,24,40,.06);}
.st-key-aimain [data-testid="stChatInput"]:focus-within {border-color:var(--blue); box-shadow:0 0 0 3px rgba(37,99,235,.12);}
.st-key-aimain [data-testid="stChatInput"] textarea {font-size:15px;}
.st-key-aimain [data-testid="stChatInputSubmitButton"] {background:var(--blue); color:#fff; border-radius:10px;}
.st-key-aimain [data-testid="stChatMessage"] {background:#fff; border:1px solid var(--line2); border-radius:14px;
    padding:12px 16px;}
.st-key-aimain [data-testid="stChatMessage"]:has([data-testid="stChatMessageAvatarUser"]) {background:#EFF4FF;
    border-color:#DBE7FE;}
.st-key-aimain [data-testid="stChatMessageAvatarUser"] {background:var(--blue); color:#fff;}
.st-key-aimain [data-testid="stChatMessageAvatarAssistant"] {background:var(--navy); color:#fff;}
/* AI Assistant landing: pill suggestion chips + large input card */
.st-key-aichips {flex-direction:row !important; flex-wrap:wrap; justify-content:center; gap:12px !important;
    margin:6px auto 22px; max-width:820px;}
.st-key-aichips > div {width:auto !important; flex:0 0 auto;}
.st-key-aichips button {border-radius:999px !important; border:1px solid var(--line) !important; background:#fff;
    padding:8px 18px 8px 10px; min-height:44px; box-shadow:0 1px 2px rgba(16,24,40,.05); color:var(--ink2);}
.st-key-aichips button p {font-size:14.5px; font-weight:500;}
.st-key-aichips button:hover {border-color:#BFD3FB !important; background:#F8FBFF; color:var(--ink);}
.st-key-aichips button span[data-testid="stIconMaterial"] {width:28px; height:28px; border-radius:50%; font-size:17px;
    display:inline-flex; align-items:center; justify-content:center; background:#EFF4FF; color:var(--blue);}
.st-key-aichips > div:nth-child(2) button span[data-testid="stIconMaterial"] {background:#E6F6F3; color:var(--ok);}
.st-key-aichips > div:nth-child(3) button span[data-testid="stIconMaterial"] {background:#FEF3F2; color:var(--crit);}
.st-key-aichips > div:nth-child(4) button span[data-testid="stIconMaterial"] {background:#FFFAEB; color:var(--warn);}
.ai-welcome {padding:13vh 0 22px !important;}
.ai-welcome h2 {font-size:34px !important; font-weight:600 !important; letter-spacing:-.01em;}
.st-key-aimain [data-testid="stChatInput"] {max-width:780px; margin:0 auto; border-radius:20px !important;
    box-shadow:0 10px 28px -12px rgba(16,24,40,.28) !important; padding:8px 8px 8px 6px;}
.st-key-aimain [data-testid="stChatInput"] textarea {min-height:72px; font-size:15.5px !important;}
.st-key-aimain [data-testid="stChatInputSubmitButton"] {border-radius:50% !important; width:40px; height:40px;}
.ai-hint {text-align:center; font-size:12px; color:#98A2B3; margin-top:2px;}
.ai-model {font-size:12px !important; border:1px solid var(--line); border-radius:8px; padding:2px 8px;}
.st-key-aiside [data-testid="stButton"] button[kind="secondary"] {justify-content:flex-start;}
@media (max-width: 1000px) {.st-key-aiside, .st-key-aimain {min-height:auto;}}
</style>""", unsafe_allow_html=True)


# ---------------------------------------------------------------- helpers
def esc(x):
    return html.escape(str(x))


def ist(t, fmt="%d-%b %H:%M:%S"):
    return t.astimezone(IST).strftime(fmt) if t is not None else ""


def ago(t):
    if t is None:
        return "no data yet"
    m = (analytics.now_utc() - t).total_seconds() / 60
    return "just now" if m < 1 else f"{m:.0f} min ago" if m < 60 else f"{m / 60:.1f} h ago" if m < 48 * 60 \
        else f"{m / 1440:.0f} days ago"


def kpi_card(col, icon, label, value, color, sub="", delta=""):
    col.markdown(f"<div class='kpi' style='--rgb:{RGB.get(color, RGB[BLUE])}'><div class='ic'><svg viewBox='0 0 24 24'>"
                 f"{ICONS[icon]}</svg></div><div class='t'>{esc(label)}</div>"
                 f"<div class='v'>{esc(value)}</div><div class='s'>{delta or esc(sub)}</div></div>",
                 unsafe_allow_html=True)


# what each page KPI counts (icon, one line) - descriptions only explain the number, they add no data
STAT_META = {
    "Orders": ("list", "IO orders in the selected period"), "Failed": ("x", "latest status ERROR"),
    "Successful": ("check", "latest status SUCCESS"), "Open": ("loader", "still PLANNED or PENDING"),
    "SLA at risk": ("clock", "open longer than the order SLA"),
    "Success rate": ("percent", "successful of finished orders"),
    "Open alerts": ("bell", "health-rule violations still open"), "Critical": ("alert", "open, severity Critical"),
    "Warnings": ("alert", "open, severity Warning"), "Affected applications": ("layers", "applications with an open alert"),
    "Other events (60 min)": ("pulse", "AppDynamics events, last 60 min"),
    "Incidents": ("incident", "ServiceNow incidents in the period"), "Critical (P1) open": ("alert", "priority 1, not resolved"),
    "High (P2) open": ("alert", "priority 2, not resolved"), "In progress": ("loader", "state In Progress"),
    "Unassigned": ("user", "open incidents without an assignee"),
}


def tier_cards(tiers, ak):
    """Service health by tier: one card per AppDynamics tier (same data as before: application, tier, status,
    open critical / warning alerts, alerts all time) - alerting tiers first."""
    pct = ak["service_health_pct"]
    head = (f"<div class='sec-h'>Service health by tier<span>{ak['tiers_unhealthy']} of {ak['tiers_monitored']} tiers "
            f"alerting · {pct if pct is not None else '-'}% healthy</span></div>")
    if not tiers:
        st.markdown(head + "<div class='muted'>No tiers seen in AppDynamics yet.</div>", unsafe_allow_html=True)
        return
    cards = []
    for t in sorted(tiers, key=lambda t: (-t["open_critical"], -t["open_warning"], t["application"], t["tier"])):
        state, c = (("CRITICAL", RED) if t["open_critical"] else ("WARNING", AMBER) if t["open_warning"] else
                    ("HEALTHY", GREEN))
        cards.append(f"<div class='tier' style='--c:{c}'><div class='tier-top'><span class='tier-n'><span class='tier-i'>"
                     f"<svg viewBox='0 0 24 24'>{ICONS['layers']}</svg></span>{esc(t['tier'])}</span>"
                     f"<span class='tier-b'>{state}</span></div><div class='tier-a'>{esc(t['application'])}</div>"
                     f"<div class='tier-m'><div><b style='color:{RED if t['open_critical'] else 'inherit'}'>"
                     f"{t['open_critical']}</b>open critical</div><div><b style='color:"
                     f"{AMBER if t['open_warning'] else 'inherit'}'>{t['open_warning']}</b>open warning</div>"
                     f"<div><b>{esc(t.get('alerts_total', '-'))}</b>alerts, all time</div></div></div>")
    st.markdown(head + "<div class='tier-grid'>" + "".join(cards) + "</div>", unsafe_allow_html=True)


def stat(col, label, value, color=BLUE):
    kpi_row(col, [(label, value, color)])


def kpi_row(where, items):
    """Solid colour KPI cards (label, value, colour) in one grid: one row when the cards fit comfortably,
    otherwise 3 per row - never squeezed. Icon and one-line description come from STAT_META."""
    cards = []
    for label, value, color in items:
        icon, desc = STAT_META.get(label, ("pulse", ""))
        cards.append(f"<div class='kpi' style='--rgb:{RGB.get(color, RGB[BLUE])}'><div class='ic'><svg viewBox='0 0 24 24'>"
                     f"{ICONS[icon]}</svg></div><div class='t'>{esc(label)}</div>"
                     f"<div class='v'>{esc('-' if value is None else value)}</div><div class='s'>{esc(desc)}</div></div>")
    where.markdown(f"<div class='kgrid-w'><div class='kgrid n{len(items)}'>{''.join(cards)}</div></div>",
                   unsafe_allow_html=True)


def health_color(pct):
    if pct is None:
        return GREY
    return GREEN if pct >= 90 else AMBER if pct >= 70 else RED


def style(fig, height, legend=False):
    fig.update_layout(height=height, margin=dict(l=6, r=6, t=6, b=6), paper_bgcolor="rgba(0,0,0,0)",
                      plot_bgcolor="rgba(0,0,0,0)", font=dict(color="#344054", size=12), showlegend=legend,
                      legend=dict(orientation="h", y=1.12, x=0, font=dict(size=11), title_text=""), bargap=0.25)
    fig.update_xaxes(gridcolor="#EEF2F6", zeroline=False, title=None)
    fig.update_yaxes(gridcolor="#EEF2F6", zeroline=False, title=None)
    return fig


def show(fig):
    st.plotly_chart(fig, use_container_width=True, config=CHART)


def empty(text, height=200):
    st.markdown(f"<div style='height:{height}px;display:flex;align-items:center;justify-content:center;"
                f"color:#667085;font-size:13px'>{esc(text)}</div>", unsafe_allow_html=True)


def donut(labels, values, colors, center, height):
    fig = go.Figure(go.Pie(labels=labels, values=values, hole=0.64, sort=False, marker=dict(colors=colors),
                           textinfo="value", hovertemplate="%{label}: %{value}<extra></extra>"))
    fig.add_annotation(text=center, showarrow=False, font=dict(size=15, color="#172B4D"))
    style(fig, height, legend=True)
    fig.update_layout(legend=dict(orientation="v", y=0.5, x=1.02, yanchor="middle"))
    show(fig)


TABLE_STATUS = {"status": STATUS_COLORS, "state": {"OPEN": RED, "CLOSED": GREEN, "EVENT": BLUE, "New": RED,
                                                  "In Progress": BLUE, "On Hold": AMBER, "Resolved": GREEN,
                                                  "Closed": GREEN},
                "severity": SEV_COLORS, "priority": PRIORITY_COLORS}


def premium(df, styler, id_col):
    """The look of the main tables (nothing in the data changes): status-like columns as coloured tags, the id
    column in bold teal."""
    sty = styler if styler is not None else df.style
    m = getattr(sty, "map", None) or sty.applymap
    for col, colours in TABLE_STATUS.items():
        if col in df.columns:
            sty = m(lambda v, c=colours: (f"color:{c[v]}; background-color:{c[v]}22; font-weight:700"
                                          if v in c else ""), subset=[col])
            m = getattr(sty, "map", None) or sty.applymap
    if id_col in df.columns:
        sty = m(lambda v: "color:#2563EB; font-weight:700", subset=[id_col])
    return sty


def table_pick(df, key, id_col, styler=None, **kw):
    """A table where clicking a cell (or a row) picks that record. Returns the picked id only for a NEW click.
    styler (optional) = the same rows with colours (pandas Styler); the row order must be the same as df."""
    if df.empty:
        st.dataframe(df, **kw)
        return None
    # The table gets a new key after every pick, so it is drawn again with NO cell selected. Otherwise the clicked
    # cell stays selected: the next click on it only un-selects it, and a refresh or tab change can lose the click.
    styler = premium(df, styler, id_col)
    wide = ("message", "health rule", "short_description", "description", "summary", "error")
    kw.setdefault("column_config", {c: st.column_config.Column(c.upper(), width="large" if c.lower() in wide else
                                                               "medium" if c == id_col else None) for c in df.columns})
    if ROW_HEIGHT:
        kw.setdefault("row_height", 38)
    n = st.session_state.get(key + "_n", 0)
    tab = st.session_state.get("main_tab", "")   # also new when its tab is opened: a table drawn in a hidden tab
    ev = st.dataframe(styler if styler is not None else df, key=f"{key}_{n}_{tab}", on_select="rerun",
                      selection_mode="single-cell" if CELL_SELECT else "single-row", **kw)
    sel = ev.selection if ev is not None else {}
    cells, rows = list(sel.get("cells", []) or []), list(sel.get("rows", []) or [])
    pos = cells[0][0] if cells else rows[0] if rows else None
    if pos is None or pos >= len(df):
        return None
    st.session_state[key + "_n"] = n + 1          # next run: a fresh table, every click counts again
    return df.iloc[pos][id_col]


# ---------------------------------------------------------------- premium table (HTML rows; a click opens the pop-up)
def pill(text, color, solid=False, tag=False):
    """Coloured status / priority badge (tag = square corners, no dot)."""
    if text in (None, ""):
        return "<span class='pt-mute'>–</span>"
    return (f"<span class='pill{' solid' if solid else ''}{' tag' if tag else ''}' style='--rgb:{RGB.get(color, RGB[GREY])}'>"
            f"{esc(text)}</span>")


def two(main, sub, cls=""):
    """A cell with a main line and a small grey second line."""
    return (f"<span class='pt-main {cls}'>{main}</span>" +
            (f"<span class='pt-sub'>{sub}</span>" if sub not in (None, "") else ""))


def ell(text, cls="", lines=2):
    """Long text: up to 2 lines, then cut with '…' (the full text is in the pop-up)."""
    if text in (None, ""):
        return "<span class='pt-mute'>–</span>"
    return f"<span class='pt-ell {cls}' style='-webkit-line-clamp:{lines}' title='{esc(text)}'>{esc(text)}</span>"


def _min_px(track):
    m = re.search(r"(\d+)px", track)
    return int(m.group(1)) if m else 100


def _sort_click(key, idx):
    cur = st.session_state.get(key + "_sort")
    # first click: ascending, second: descending, third: back to the page's normal order
    st.session_state[key + "_sort"] = (idx, True) if not cur or cur[0] != idx else (idx, False) if cur[1] else None
    st.session_state[key + "_page"] = 1


def ptable(key, rows, cols, row_id, title="", sub="", empty_text="No rows for this selection.", footer=True):
    """The premium table used on IO Orders, AppDynamics and ServiceNow.
    rows: the records, already filtered and in the page's normal order.
    cols: (header, grid track, cell(row) -> html, sort value(row)). Clicking a header sorts by that column.
    Returns the id of the row the user clicked (only in the run of that click), else None."""
    n = len(rows)
    sort = st.session_state.get(key + "_sort")
    if sort and sort[0] < len(cols):
        idx, asc = sort
        val = cols[idx][3]
        rows = sorted(rows, key=lambda r: (val(r) is None, val(r) if val(r) is not None else 0), reverse=not asc)
        if not asc:          # empty values stay at the end
            rows = [r for r in rows if val(r) is not None] + [r for r in rows if val(r) is None]
    per = int(st.session_state.get(key + "_per", 20))
    pages = max(1, -(-n // per))
    page = min(max(1, st.session_state.get(key + "_page", 1)), pages)
    st.session_state[key + "_page"] = page
    shown = rows[(page - 1) * per: page * per]
    grid = " ".join(c[1] for c in cols) + " 34px"
    minw = sum(_min_px(c[1]) for c in cols) + 34
    st.markdown(f"<style>.st-key-ptblh_{key}, .st-key-ptbls_{key} .pt-row {{grid-template-columns:{grid};}}"
                f".st-key-ptbls_{key} > * {{min-width:{minw}px;}}</style>", unsafe_allow_html=True)
    picked = None
    with st.container(key=f"ptblc_{key}"):
        if title:
            st.markdown(f"<div class='pt-title'>{title}<span>{sub}</span></div>", unsafe_allow_html=True)
        with st.container(key=f"ptbls_{key}"):
            with st.container(key=f"ptblh_{key}"):
                for i, c in enumerate(cols):
                    arrow = ("  ▲" if sort[1] else "  ▼") if sort and sort[0] == i else ""
                    st.button(c[0] + arrow, key=f"ptsort_{key}_{i}", on_click=_sort_click, args=(key, i),
                              use_container_width=True)
            if not shown:
                st.markdown(f"<div class='pt-empty'>{esc(empty_text)}</div>", unsafe_allow_html=True)
            for i, r in enumerate(shown):
                rid = row_id(r)
                with st.container(key=f"ptblr_{key}_{i}"):
                    st.markdown("<div class='pt-row'>" + "".join(f"<div>{c[2](r)}</div>" for c in cols) +
                                "<div class='pt-chev'>›</div></div>", unsafe_allow_html=True)
                    if st.button(str(rid), key=f"ptrow_{key}_{rid}"):
                        picked = rid
        if not footer:
            return picked
        with st.container(key=f"ptblf_{key}"):
            a = (page - 1) * per + 1 if n else 0
            st.markdown(f"<div class='pt-count'>Showing <b>{a}–{min(page * per, n)}</b> of <b>{n}</b> · click a row "
                        f"to open its pop-up</div>", unsafe_allow_html=True)
            lo = max(1, min(page - 2, pages - 4))
            st.button("‹", key=f"ptpg_{key}_prev", disabled=page <= 1,
                      on_click=lambda: st.session_state.update({key + "_page": page - 1}))
            for p in range(lo, min(pages, lo + 4) + 1):
                st.button(str(p), key=f"ptpg_{key}_{p}", type="primary" if p == page else "secondary",
                          on_click=lambda p=p: st.session_state.update({key + "_page": p}))
            st.button("›", key=f"ptpg_{key}_next", disabled=page >= pages,
                      on_click=lambda: st.session_state.update({key + "_page": page + 1}))
            st.markdown("<div class='pt-count' style='margin-left:18px'>Rows per page</div>", unsafe_allow_html=True)
            st.session_state.setdefault(key + "_per", 20)
            st.selectbox("Rows per page", [10, 20, 50, 100], key=key + "_per", label_visibility="collapsed",
                         on_change=lambda: st.session_state.update({key + "_page": 1}))
    return picked


# ---------------------------------------------------------------- date range + download (like standard dashboards)
PERIODS = {"All data": None, "Last 24 hours": 1, "Last 2 days": 2, "Last 7 days": 7, "Last 30 days": 30,
           "Custom dates": "custom"}
EXCEL = importlib.util.find_spec("openpyxl") is not None


def period_filter(cols, key):
    """'Date range' selector: presets or a From-To calendar (IST days). Returns (start_utc, end_utc, file label);
    start/end are None for 'All data'. End is exclusive."""
    choice = cols[0].selectbox(":material/calendar_month: Date range", list(PERIODS), key=key)
    now = analytics.now_utc()
    if PERIODS[choice] is None:
        return None, None, "all-data"
    if PERIODS[choice] != "custom":
        return now - timedelta(days=PERIODS[choice]), now + timedelta(minutes=1), choice.lower().replace(" ", "-")
    today = now.astimezone(IST).date()
    picked = cols[1].date_input("From - to (IST)", value=(today - timedelta(days=6), today), max_value=today,
                                key=key + "_dates", format="DD/MM/YYYY")
    picked = list(picked) if isinstance(picked, (list, tuple)) else [picked]
    first, last = (picked + picked)[:2] if picked else (today, today)
    start = datetime.combine(first, datetime.min.time(), tzinfo=IST).astimezone(timezone.utc)
    end = datetime.combine(last + timedelta(days=1), datetime.min.time(), tzinfo=IST).astimezone(timezone.utc)
    return start, end, f"{first:%Y-%m-%d}_to_{last:%Y-%m-%d}"


def in_period(times, start, end):
    """True when any of the times falls in [start, end) - or always, for 'All data'."""
    return start is None or any(t is not None and start <= t < end for t in times)


def data_span(times, what):
    times = [t for t in times if t is not None]
    if not times:
        return f"No {what} stored yet."
    return f"{what[0].upper() + what[1:]} available from {ist(min(times), '%d-%b-%Y %H:%M')} to {ist(max(times), '%d-%b-%Y %H:%M')} IST."


@st.cache_data(max_entries=8, show_spinner=False)
def to_excel(df, sheet):
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as w:
        df.to_excel(w, index=False, sheet_name=sheet[:31])
    return buf.getvalue()


def _download(col, label, data, name, mime, key):
    try:                                              # newer Streamlit: downloading does not rerun the page
        col.download_button(label, data, file_name=name, mime=mime, key=key, on_click="ignore",
                            icon=":material/download:", use_container_width=True)
    except TypeError:
        col.download_button(label, data, file_name=name, mime=mime, key=key, use_container_width=True)


def downloads(cols, df, name, label):
    """CSV (opens in Excel) and Excel download of exactly the rows shown for the selected date range + filters."""
    if df.empty:
        cols[0].caption("Nothing to download for this selection.")
        return
    stamp = analytics.now_utc().astimezone(IST).strftime("%Y%m%d-%H%M")
    _download(cols[0], f"CSV ({len(df)} rows)", df.to_csv(index=False).encode("utf-8-sig"),
              f"{name}_{label}_{stamp}.csv", "text/csv", f"{name}_csv")
    if EXCEL:
        _download(cols[1], "Excel", to_excel(df, name), f"{name}_{label}_{stamp}.xlsx",
                  "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", f"{name}_xlsx")


# ---------------------------------------------------------------- live series (computed from the stored data)
def health_trend(alerts, topology=None, minutes=60):
    """Service health % minute by minute: share of monitored AppD tiers without an open health-rule violation.
    The line starts when the dashboard first knew the tiers (topology) or saw the first alert."""
    now = analytics.now_utc()
    tiers = analytics.monitored_tiers(alerts, topology)
    if not tiers:
        return pd.DataFrame()
    spans = [((a["application"], a["tier"]), a["first_seen"], a["last_update"] if a["state"] == "CLOSED" else None)
             for a in alerts if a["state"] in ("OPEN", "CLOSED") and a["first_seen"]]
    known = [a["first_seen"] for a in alerts if a["first_seen"]] + \
            [analytics.parse_utc(x["received_at"]) for x in topology or [] if x.get("received_at")]
    first = min(known, default=now)
    t = max(now - timedelta(minutes=minutes), first).replace(second=0, microsecond=0)
    points = []
    while True:
        bad = {k for k, s, e in spans if s <= t and (e is None or e > t)}
        points.append({"time": t.astimezone(IST), "health": round(100 * (len(tiers) - len(bad)) / len(tiers), 1)})
        if t >= now:
            break
        t = min(t + timedelta(minutes=1), now)
    return pd.DataFrame(points)


def trend_drops(df, alerts, n=2):
    """Where the health line drops, the alert(s) that opened at that moment (exact, from the AppD data)."""
    out = []
    for i in range(1, len(df)):
        if df["health"].iloc[i] < df["health"].iloc[i - 1]:
            t0 = df["time"].iloc[i - 1].to_pydatetime().astimezone(timezone.utc)
            t1 = df["time"].iloc[i].to_pydatetime().astimezone(timezone.utc)
            opened = [a for a in alerts if a["state"] in ("OPEN", "CLOSED") and a["first_seen"]
                      and t0 < a["first_seen"] <= t1]
            if opened:
                a = opened[0]
                label = f"{a['tier']}: {agent._clip(a['health_rule'] or a['kind'], 40)}" + \
                        (f" (+{len(opened) - 1} more)" if len(opened) > 1 else "")
                out.append((df["time"].iloc[i], df["health"].iloc[i], label))
    return out[-n:]


def alert_activity(events, minutes=60):
    """AppDynamics events per minute by severity (last N minutes), gaps filled with 0."""
    now = analytics.now_utc().replace(second=0, microsecond=0)
    sev = {"ERROR": "Critical", "WARN": "Warning", "INFO": "Info"}
    c = Counter()
    for e in events:
        t = analytics.parse_utc(e.get("time"))
        if t and t >= now - timedelta(minutes=minutes):
            c[(t.replace(second=0, microsecond=0), sev.get(e.get("severity"), "Info"))] += 1
    rows = [{"time": (now - timedelta(minutes=i)).astimezone(IST), "severity": s,
             "events": c[(now - timedelta(minutes=i), s)]} for i in range(minutes, -1, -1) for s in SEV_COLORS]
    return pd.DataFrame(rows)


def kafka_stream(minutes=30):
    """Messages stored from Kafka per minute, by source (from received_at in SQLite)."""
    con = event_store.connect()
    c = Counter()
    try:
        for table, src in (("appdynamics_alerts", "AppDynamics"), ("servicenow_incidents", "ServiceNow"),
                           ("io_orders", "IO Orders")):
            for minute, n in con.execute(
                    f"SELECT substr(received_at,1,16), count(*) FROM {table} "
                    f"WHERE received_at >= strftime('%Y-%m-%dT%H:%M', 'now', '-{minutes} minutes') GROUP BY 1"):
                c[(minute, src)] = n
    finally:
        con.close()
    now = analytics.now_utc().replace(second=0, microsecond=0)
    rows = []
    for i in range(minutes, -1, -1):
        t = now - timedelta(minutes=i)
        for src in ("AppDynamics", "ServiceNow", "IO Orders"):
            rows.append({"time": t.astimezone(IST), "source": src, "messages": c[(t.strftime("%Y-%m-%dT%H:%M"), src)]})
    return pd.DataFrame(rows)


def service_rows(s):
    """One row per AppDynamics tier (service): health and open alerts - exact. AppDynamics only: ServiceNow
    incidents belong to IO orders, not to AppDynamics tiers."""
    rows = []
    for t in s["tier_health"]:
        status = "Critical" if t["open_critical"] else "Warning" if t["open_warning"] else "Healthy"
        rows.append({"service": t["tier"], "app": t["application"], "status": status,
                     "critical": t["open_critical"], "warning": t["open_warning"],
                     "alerts": t["open_critical"] + t["open_warning"]})
    order = {"Critical": 0, "Warning": 1, "Healthy": 2}
    return sorted(rows, key=lambda r: (order[r["status"]], -r["alerts"], r["service"]))


# ---------------------------------------------------------------- what is NEW (live) vs loaded earlier
def is_new(t):
    """NEW = it happened in its source system (MongoDB, AppDynamics, ServiceNow) in the last NEW_MINUTES.
    The source time is used, not the Kafka arrival time: a producer restart re-sends old records, and those
    must not look new."""
    return t is not None and (analytics.now_utc() - t).total_seconds() <= NEW_MINUTES * 60


def when(t):
    """Time only for today (IST), date and time for anything older - so an old record never looks like now."""
    if t is None:
        return ""
    return ist(t, "%H:%M:%S") if t.astimezone(IST).date() == analytics.now_utc().astimezone(IST).date() \
        else ist(t, "%d-%b %H:%M")


def styled(df, rules):
    """The table with coloured cells: rules = {column: function(value) -> css}."""
    sty = df.style
    for col, fn in rules.items():
        if col in df.columns:
            sty = (getattr(sty, "map", None) or sty.applymap)(fn, subset=[col])
    return sty


NEW_RULE = {"new": lambda v: NEW_CSS if v == "NEW" else ""}


def appd_text(e):
    """An AppDynamics event in AppDynamics' own words (its event description), e.g. 'Health rule violation started
    (CRITICAL) on Tier: ORDER_SERVICE. JVM heap used (%) 97.0 (warning > 85.0, critical > 95.0)'."""
    return agent._clip(e.get("summary") or e.get("health_rule") or e.get("event_type") or "event", 140)


def live_events(limit=6):
    """The latest events of all sources (see _latest_events), at most 6."""
    return _latest_events()[:limit]


@st.cache_data(ttl=5, show_spinner=False)
def _latest_events(limit=6):
    """The latest events of all sources, newest first by the time they happened in the source, each with the time
    the record was stored for the dashboard (received_at, written by the consumer) and whether the source time has
    seconds (only then can a delay in seconds be measured). Old records re-sent by a producer restart keep their
    old source time. Read once every 5 s and shared by the header and the live events panel."""
    tl = event_store.read_timeline()
    out, seen = [], set()
    for e in tl["appd"]:
        out.append((analytics.parse_utc(e.get("time")), "AppDynamics", appd_text(e),
                    analytics.parse_utc(e.get("received_at")), True))
    for r in tl["orders"]:
        out.append((analytics.parse_utc(r.get("createdDate")), "IO Orders",
                     f"order {str(r['orderId'])[:8]} {r['status']}", analytics.parse_utc(r.get("received_at")), True))
    for h in sorted(tl["snow"], key=lambda h: h.get("received_at") or ""):
        key = (h.get("number"), h.get("state"), h.get("assigned_to"), h.get("updated"))
        if key in seen:                                    # the same version re-sent by a producer restart
            continue
        seen.add(key)
        out.append((analytics.parse_local(h.get("updated")), "ServiceNow",
                    f"{h['number']} {h['state']} ({h['priority']})" +
                    (f" - {h['assigned_to']}" if h.get("assigned_to") else ""),
                    analytics.parse_utc(h.get("received_at")), len(str(h.get("updated") or "")) >= 19))
    out = [x for x in out if x[0] is not None]
    out.sort(key=lambda x: x[0], reverse=True)
    return out[:limit]


def ingestion_delay(t, received, precise):
    """Delay = Dashboard Received - Event Time, in seconds, with the reason when it cannot be shown:
    ('ok', seconds) | ('resent', None): stored more than 10 min after it happened = re-sent / replayed after a
    producer restart (its first receipt time was overwritten) | ('na', reason): a time missing, a source time without
    seconds, or received before it happened (the two clocks differ)."""
    if not (t and received):
        return "na", "a timestamp is missing"
    if not precise:
        return "na", "the source time has no seconds"
    d = (received - t).total_seconds()
    if d < 0:
        return "na", "received before the source time - the two clocks differ"
    if d >= journey.RESENT_AFTER.total_seconds():
        return "resent", None
    return "ok", d


def render_live_events():
    """Latest live events: when it happened in the source system, the source and what happened."""
    rows = live_events()
    n_new = sum(1 for t, *_ in rows if is_new(t))
    with st.container(border=True):
        st.markdown("<div class='sec'>Latest Live Events <span class='le-srcs'>(ServiceNow, IO Orders, AppDynamics)"
                    "</span>" + (f"<span class='newb'>{n_new} NEW</span>" if n_new else "") + "</div>",
                    unsafe_allow_html=True)
        if not rows:
            empty("Waiting for the first event...", 60)
            return
        html_rows = ["<div class='le le-h'><span>Event Time (IST)</span><span>Source</span><span>Event Details</span>"
                     "</div>"]
        for t, src, what, _received, _precise in rows:
            html_rows.append(f"<div class='le'><span class='tm'>{ist(t, '%d-%b %H:%M:%S')}</span>"
                             f"<span class='src' style='background:{SOURCE_COLORS.get(src, GREY)}'>{esc(src)}</span>"
                             f"<span class='le-w'>{esc(what)}"
                             + ("<span class='newb'>NEW</span>" if is_new(t) else "") + "</span></div>")
        st.markdown("<div class='le-t'>" + "".join(html_rows) + "</div>", unsafe_allow_html=True)
        st.markdown(
            "<div class='le-note'><b>Event Time:</b> when the event happened in the source system (ServiceNow, MongoDB "
            f"IO Orders or AppDynamics). &nbsp;<b>NEW</b> = in the last {NEW_MINUTES} min. &nbsp;The screen refreshes "
            "every 15 s.</div>", unsafe_allow_html=True)


# ---------------------------------------------------------------- status of the data sources (true checks)
@st.cache_resource(show_spinner=False)
def _status_checker():
    """The data-source checks (Kafka broker, Splunk container, AI server) take 1-3 s; they run in the background every
    30 s, so a click or a refresh never waits for them. The screen shows the latest result (at most 30 s old)."""
    box = {"value": None}

    def loop():
        while True:
            try:
                box["value"] = _check_sources()
            except Exception:                                    # never stop the background loop
                pass
            time.sleep(30)
    threading.Thread(target=loop, daemon=True).start()
    return box


def source_status():
    box = _status_checker()
    if box["value"] is None:                       # only the very first time: wait for the first check
        box["value"] = _check_sources()
    return box["value"]


def _check_sources():
    out = {}
    con = event_store.connect()
    try:
        for table, name in (("appdynamics_alerts", "AppDynamics"), ("servicenow_incidents", "ServiceNow"),
                            ("io_orders", "IO Orders")):
            last, n = tuple(con.execute(f"SELECT max(received_at), count(*) FROM {table}").fetchone())
            out[name] = (analytics.parse_utc(last) if last else None, n)
        seen, tiers = tuple(con.execute("SELECT max(last_seen), count(*) FROM appdynamics_tiers").fetchone())
        out["AppD tiers"] = (analytics.parse_utc(seen) if seen else None, tiers)
    finally:
        con.close()
    try:
        from confluent_kafka.admin import AdminClient
        topics = set(AdminClient({"bootstrap.servers": KAFKA_SERVER}).list_topics(timeout=3).topics)
        out["Kafka"] = (len(TOPICS & topics) == len(TOPICS), f"{len(TOPICS & topics)} of 3 topics")
    except Exception:
        out["Kafka"] = (False, "broker not reachable")
    try:
        r = subprocess.run(["docker", "inspect", "-f", "{{.State.Running}}", splunk_client.SPLUNK_CONTAINER],
                           capture_output=True, text=True, timeout=5)
        running = r.stdout.strip() == "true"
    except (OSError, subprocess.TimeoutExpired):
        running = False
    out["Splunk"] = (running, bool(os.getenv("SPLUNK_PASSWORD")))
    out["AI"] = agent.model_status()
    return out


def source_health(ss):
    """The state of every data source shown in the sidebar.
    live = green (data received and pipeline up), amber = data present but not current / partly available, red = not
    available. AppDynamics is current when it was heard from (an alert event or the tier check) in the last 15 min."""
    now, kafka_ok = analytics.now_utc(), ss["Kafka"][0]
    out = []
    last, n = ss["AppDynamics"]
    seen, tiers = ss["AppD tiers"]
    recent = [t for t in (last, seen) if t and (now - t).total_seconds() < 15 * 60]
    out.append({"key": "appd", "name": "AppDynamics", "last": last,
                "color": GREEN if kafka_ok and recent else AMBER if n or tiers else RED,
                "meta": f"last event {ago(last)}" if n else f"{tiers} tiers monitored, no alerts yet" if tiers
                else "no data yet"})
    for key, name in (("snow", "ServiceNow"), ("orders", "IO Orders")):
        last, n = ss[name]
        out.append({"key": key, "name": name if name != "IO Orders" else "IO Orders (MongoDB)", "last": last,
                    "color": GREEN if kafka_ok and n else AMBER if kafka_ok or n else RED,
                    "meta": f"last change {ago(last)}" if n else "waiting for the first record"})
    out.append({"key": "kafka", "name": "Kafka", "last": None, "color": GREEN if kafka_ok else RED,
                "meta": ss["Kafka"][1]})
    running, pw = ss["Splunk"]
    out.append({"key": "splunk", "name": "Splunk", "last": None,
                "color": GREEN if running and pw else AMBER if running else RED,
                "meta": "searchable" if running and pw else "password not set" if running else "container not running"})
    ai = ss["AI"]
    out.append({"key": "ai", "name": f"AI ({ai['model']})", "last": None,
                "color": GREEN if ai["online"] and ai["installed"] else AMBER if ai["online"] else RED,
                "meta": "online - busy answering" if ai["processor"] == "busy" else f"{ai['processor']} - loaded"
                if ai["loaded"] else "online" if ai["online"] else "offline"})
    return out


@st.cache_data(ttl=300, show_spinner=False)
def cached_logs(order_id):
    return splunk_client.order_logs(order_id)


@st.cache_data(ttl=5, show_spinner=False)
def get_snapshot():
    """The live data, built ONCE every 5 s and shared by all the tabs (each tab used to build it again on every
    click, which made the page slow)."""
    return analytics.snapshot()


def show_sources(srcs):
    """Sources of an AI answer, collapsed under the answer (like citations in a chat assistant)."""
    if not srcs:
        return
    label = {"sop": "SOP", "internal": "Runbook", "external": "Vendor documentation"}
    with st.expander(f"Sources ({len(srcs)}) - retrieved by RAG, {rag.method_text()}"):
        for x in srcs:
            link = f" - [{x['url']}]({x['url']})" if x.get("url") else ""
            st.markdown(f"- **{label.get(x['kind'], 'Knowledge')}** - {x['title']} `[{x['id']}]` - "
                        f"relevance {x['score']}{link}")


def ai_box(key):
    """Show an AI answer generated earlier in this session."""
    res = st.session_state.get(key)
    if res:
        st.caption(f"Generated by {ai_engine.MODEL} + RAG at {res[1]}")
        st.markdown(res[0])
        show_sources(res[2])


def ai_answer(key, prepare, *args, fallback=None):
    """Collect evidence and knowledge (RAG), then STREAM the answer so text appears within seconds."""
    t0 = time.time()
    with st.spinner("Collecting evidence and knowledge..."):
        messages, retrieved = prepare(*args)
    text = st.write_stream(agent.stream_full(messages, 600))       # continued automatically, never cut
    srcs = rag.sources(retrieved)
    if str(text).startswith("AI model not reachable"):
        agent.record(ok=False)
        if fallback:
            fallback()
        return
    note = agent.fact_check(str(text), get_snapshot())      # counts in the AI text are checked against the KPIs
    if note:
        st.markdown(note)
        text = f"{text}{note}"
    agent.record(time.time() - t0, tools=1, corrected=bool(note))
    show_sources(srcs)
    st.session_state[key] = (text, ist(analytics.now_utc(), "%H:%M:%S IST"), srcs)


def prepare_order_diag(order, logs, incidents):
    """Order diagnosis. Error in the SOP -> the normal RCA with the exact SOP entry. Error NOT in the SOP -> no
    knowledge at all is sent (no other SOP entry, no document) and the AI is told not to give fix steps."""
    if not order["last_error"] or sop_knowledge.match(order["last_error"]):
        return ai_engine.prepare_order_rca(order, logs, incidents)
    inc = "\n".join(f"INCIDENT FOR THIS ERROR {i['number']} {i['priority']} {i['state']}: {i['short_description']}"
                    for i in incidents)
    records = (f"ORDER {order['orderId']} type {order['orderType']} stack {order['stack']}, latest status "
               f"{order['status']}, attempts {order['attempts']} (failed {order['failed_attempts']}).\n"
               f"Error message: {order['last_error']}\nSOP STATUS: {agent.NOT_IN_SOP}\n"
               f"LOG EVIDENCE:\n{ai_engine.select_evidence(logs) or 'no logs'}\n{inc}")
    user, chosen = ai_engine._fit(
        "This error is NOT IN THE SOP. Diagnose this order: 1) which microservice/step failed and the exception, "
        "2) probable root cause backed by the log evidence, 3) do NOT give resolution steps - write 'Not in SOP: no "
        "approved resolution steps exist for this error' and recommend escalating to the IO support team so the "
        "error is added to the SOP, 4) has the order recovered.", records, "", [])
    return [{"role": "system", "content": ai_engine.SYSTEM}, {"role": "user", "content": user}], chosen


def sop_fallback(message):
    """Only used when the AI model is unreachable: show the SOP entry so the demo never stops."""
    sop = sop_knowledge.match(message)
    if sop:
        st.info(f"AI unavailable - SOP reference ({sop['category']}):\n\n" +
                "\n".join(f"{i}. {x}" for i, x in enumerate(sop["solution"], 1)))


@st.cache_resource(show_spinner=False)
def keep_model_warm():
    """Keep llama3.2 loaded on the Ollama server: one tiny call every 20 min, so the AI Assistant and the AI agent do
    not wait for the model to load. (The AI Insights background runs were removed - no other LLM calls here.)"""
    def loop():
        while True:
            try:
                ai_engine.warmup()
            except Exception:                                    # never stop the background loop
                pass
            time.sleep(20 * 60)
    threading.Thread(target=loop, daemon=True).start()
    return True


keep_model_warm()


# ---------------------------------------------------------------- navigation state (cards, sidebar, tables)
BUILD = "05-Nov-2026 · premium tables"    # shown in the sidebar: tells which version is running
TAB_NAMES = ["Overview", "IO Orders", "AppDynamics Alerts", "ServiceNow Incidents", "AI Assistant", "AI Agent"]
st.session_state.setdefault("a_state", ["OPEN", "EVENT"])
st.session_state.setdefault("i_view", "All")
st.session_state.setdefault("order_pick", None)
st.session_state.setdefault("alert_pick", None)
_goto = st.session_state.pop("goto", None)        # (tab name, {filter key: value}) from a card / sidebar click
if _goto:
    for _k, _v in _goto[1].items():
        st.session_state[_k] = _v
    st.session_state["main_tab"] = _goto[0]


def go_to(tab, filters=None):
    st.session_state["goto"] = (tab, filters or {})
    st.rerun(scope="app")


def card_link(col, key, label, tab, filters):
    """The 'details' bar under a KPI card: opens the right tab with the right filter (and all dates, so the table
    shows exactly what the card counts)."""
    if col.button(label, key=key, use_container_width=True):
        go_to(tab, {"o_period": "All data", "a_period": "All data", "i_period": "All data", "a_search": "",
                    "i_search": "", "i_prio": [], **filters})


# ---------------------------------------------------------------- sidebar
NAV = [("Dashboard", ":material/dashboard:", "Overview", {}),
       ("IO Orders", ":material/shopping_cart:", "IO Orders", {}),
       ("Incidents", ":material/description:", "ServiceNow Incidents", {}),
       ("AppDynamics", ":material/monitor_heart:", "AppDynamics Alerts", {}),
       ("AI Assistant", ":material/smart_toy:", "AI Assistant", {}),
       ("AI Agent", ":material/hub:", "AI Agent", {})]

with st.sidebar:
    st.markdown("<div style='font-size:18px;font-weight:700;color:#fff'>IO Service Health</div>"
                "<div class='muted'>AI Operations</div>", unsafe_allow_html=True)
    current = st.session_state.get("main_tab", "Overview")
    for name, icon, tab, filters in NAV:
        active = tab == current
        if st.button(name, icon=icon, key=f"nav_{name}", use_container_width=True,
                     type="primary" if active else "secondary"):
            go_to(tab, filters)

    @st.fragment(run_every="30s")
    def data_sources():
        st.markdown("<div class='sec' style='margin-top:14px'>Data sources</div>", unsafe_allow_html=True)
        ss = source_status()

        def row(name, color, meta):
            st.markdown(f"<div class='ds'><span class='hd' style='background:{color}'></span>{esc(name)}"
                        f"<span class='m'>{esc(meta)}</span></div>", unsafe_allow_html=True)

        for x in source_health(ss):
            row(x["name"], x["color"], x["meta"])
        jobs = event_store.ai_overview()
        n_done = sum(1 for j in jobs if j["status"] == "done")
        n_wait = sum(1 for j in jobs if j["status"] in ("queued", "running"))
        n_types = sum(1 for k in event_store.know_all() if k["learned_at"] and k["label"])
        row("AI agent (prepares in advance)", GREEN if n_done or (jobs and not n_wait) else AMBER if jobs else GREY,
            f"{n_done} ready · {n_wait} in progress · {n_types} error types learned" if jobs else
            f"{n_types} error types learned")
        st.caption("Status checked every 30 s. Green = data received and pipeline up.")

    data_sources()
    st.divider()
    st.markdown("<div class='sec'>Settings</div>", unsafe_allow_html=True)
    auto = st.toggle("Live refresh (every 15 s · AI Agent page 5 s)", value=True)
    st.caption(f"Dashboard build {BUILD}")
    if st.button("Check AI model connection", use_container_width=True):
        ok_ai, msg = ai_engine.available()
        if ok_ai:
            st.success(msg)
        else:
            st.error(msg)

# Live refresh: only the page on screen refreshes itself (the other pages are not built at all); 15 s for the data
# pages (the producers send new data every 5-10 s), 5 s for the AI Agent page (to watch the AI work live). Paused while
# a pop-up is open, so clicking through its pages is not queued behind refreshes (a closed pop-up restarts it).
POPUP = any(k in st.session_state for k in ("pending_order", "pending_alert", "pending_incident"))
REFRESH = "15s" if auto and not POPUP else None
REFRESH_AGENT = "5s" if auto and not POPUP else None



@st.fragment(run_every=REFRESH)
def header():
    """The title bar with the refresh time and the time of the latest event, updated with the live refresh."""
    latest = live_events(1)
    last = (f" &bull; latest event {when(latest[0][0])} ({esc(latest[0][1])})" if latest else "")
    st.markdown("<div class='hdr'><div><h1>IO Service Health &mdash; AI Operations Dashboard</h1>"
                "<p>AppDynamics &bull; ServiceNow &bull; IO Orders (MongoDB) &bull; Splunk logs &bull; LLM + RAG + AI "
                "agent &nbsp;|&nbsp; Sample data (POC) &bull; IST</p></div>"
                + ("<div><div class='live'><span class='dot'></span>LIVE</div>" if source_status()["Kafka"][0] else
                   "<div><div class='live' style='color:var(--crit)'><span class='dot' style='background:var(--crit)'>"
                   "</span>NOT LIVE · Kafka not reachable, no new data</div>") +
                f"<div class='rt'>last refresh {ist(analytics.now_utc(), '%H:%M:%S')} IST{last}</div></div></div>",
                unsafe_allow_html=True)


header()

# ================================================================ POP-UPS: one record, its tracker, analysis and AI
# Click an order, an alert or an incident in its table -> a pop-up with 3 pages (arrows to slide):
#   1. the record (everything about it, with Splunk / SOP / links)
#   2. its journey end to end, in time order: source system -> Kafka -> operational store -> linked records
#   3. AI Diagnosis: the AI's answer for this record (llama3.2, in the background) + the RCA document
#   4. analysis by code (no AI): what is checked - store, Splunk, incident, error, SOP
#   (pages 3 and 4 are independent: the AI collects its own evidence with its tools; page 4 only shows it)
PJ_COLORS = {"Error": "#DC2626", "MongoDB": "#7C3AED", "Kafka": "#667085", "Splunk": "#D97706", "AppDynamics": "#2563EB",
             "ServiceNow": "#0F9D8A", "SOP": "#0D9488", "AI": "#6366F1", "Store": "#0284C7"}
PJ_PAGES = {"order": ["Order", "Order Tracker", "AI Diagnosis", "Analysis"],
            "alert": ["Alert", "Alert Tracker", "AI Diagnosis", "Analysis"],
            "incident": ["Incident", "Incident Tracker", "AI Diagnosis", "Analysis"]}
STATE_COLORS = {"OPEN": RED, "CLOSED": GREEN, "EVENT": BLUE, "New": RED, "In Progress": BLUE, "On Hold": AMBER,
                "Resolved": GREEN, "Closed": GREEN}

st.markdown("""
<style>
.pj-head {background:#F8FAFC; border:1px solid var(--line); border-left:4px solid var(--blue);
          border-radius:12px; padding:16px 18px; margin-bottom:12px;}
.pj-eye {font-size:11px; letter-spacing:.14em; text-transform:uppercase; color:var(--blue); font-weight:700;}
.pj-id {font-family:ui-monospace,Consolas,monospace; font-size:19px; color:var(--ink); font-weight:600; margin:4px 0 2px;
        overflow-wrap:anywhere;}
.pj-pill {display:inline-block; padding:2px 10px; border-radius:999px; font-size:11px; font-weight:700; color:#fff;
          margin-right:6px; vertical-align:middle;}
.pj-meta {display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:10px 18px; margin-top:12px;}
.pj-meta .k {font-size:10.5px; text-transform:uppercase; letter-spacing:.08em; color:var(--muted);}
.pj-meta .v {font-size:13.5px; color:var(--ink); font-weight:600; overflow-wrap:anywhere;}
.pj-err {background:#FEF2F2; border:1px solid #FECACA; color:#991B1B; border-radius:10px;
         padding:10px 12px; font-size:13px; margin-bottom:12px; overflow-wrap:anywhere;}
.pj-desc {background:#EFF4FF; border:1px solid #C7D7FE; color:#1E3A8A; border-radius:10px;
          padding:10px 12px; font-size:13px; margin-bottom:12px; overflow-wrap:anywhere;}
.pj-cards {display:grid; grid-template-columns:repeat(auto-fit,minmax(230px,1fr)); gap:12px;}
.pj-card {background:var(--card); border:1px solid var(--line); border-top:3px solid var(--c); border-radius:12px;
          box-shadow:var(--shadow); padding:12px 14px; min-width:0;}
.pj-card .h {font-size:11px; text-transform:uppercase; letter-spacing:.08em; color:var(--c); font-weight:700;
             margin-bottom:6px;}
.pj-card .b {font-size:13px; color:var(--ink2); line-height:1.5; overflow-wrap:anywhere;}
.pj-card .m {font-size:12px; color:var(--muted);}
.pj-card ol {margin:6px 0 0 18px; padding:0; font-size:12.5px; color:var(--ink2);}
.pj-nav {display:flex; justify-content:center; align-items:center; gap:8px; padding-top:6px; flex-wrap:wrap;}
.pj-nav span {font-size:12px; color:var(--muted); padding:4px 12px; border-radius:999px; border:1px solid var(--line);
              background:var(--card);}
.pj-nav span.on {color:#fff; background:var(--blue); border-color:var(--blue); font-weight:700;}
.pj-tl {position:relative; margin-top:4px;}
.pj-it {display:grid; grid-template-columns:92px 22px 1fr; gap:0 10px; min-height:58px;}
.pj-tm {text-align:right; font-size:13px; color:var(--ink); font-weight:700; padding-top:2px;
        font-variant-numeric:tabular-nums;}
.pj-tm span {display:block; font-size:10.5px; color:var(--muted); font-weight:500;}
.pj-rail {position:relative; display:flex; justify-content:center;}
.pj-rail::before {content:""; position:absolute; top:0; bottom:0; width:2px; background:var(--line);}
.pj-it:first-child .pj-rail::before {top:8px;} .pj-it:last-child .pj-rail::before {bottom:calc(100% - 12px);}
.pj-dot {position:relative; width:14px; height:14px; border-radius:50%; background:var(--c); margin-top:4px;
         box-shadow:0 0 0 4px #FFFFFF;}
.pj-body {padding-bottom:14px; min-width:0;}
.pj-src {display:inline-block; font-size:10px; font-weight:700; letter-spacing:.06em; text-transform:uppercase;
         color:#fff; background:var(--c); border-radius:5px; padding:1px 7px; margin-right:6px;}
.pj-ti {display:inline; font-size:13.5px; color:var(--ink); font-weight:600;}
.pj-d {font-size:12.5px; color:var(--muted); margin-top:2px; overflow-wrap:anywhere;}
.pj-via {font-size:11.5px; color:var(--blue); margin-top:3px;}
.pj-via b {color:#1D4ED8;}
.pj-tag {font-size:10.5px; color:#92400E; background:#FEF3C7; border:1px solid #FCD34D; border-radius:5px; padding:0 6px;
         margin-left:6px;}
.pj-steps {counter-reset:n; display:grid; gap:8px;}
.pj-step {display:grid; grid-template-columns:30px 1fr; gap:10px; background:var(--card); border:1px solid var(--line);
          border-radius:10px; padding:9px 12px;}
.pj-step .n {counter-increment:n; width:26px; height:26px; border-radius:50%; display:flex; align-items:center;
             justify-content:center; font-size:12px; font-weight:800; color:#fff; background:var(--c);}
.pj-step .n::before {content:counter(n);}
.pj-step .w {font-size:13px; color:var(--ink); font-weight:600;}
.pj-step .f {font-size:11.5px; color:var(--muted); margin-top:1px;}
.pj-step .r {font-size:12.5px; color:var(--ink2); margin-top:3px; overflow-wrap:anywhere;}
.pj-step code {font-size:11.5px; color:#B45309; background:#F2F4F7; padding:1px 5px; border-radius:4px;}
.pj-run {background:#F8FAFC; border:1px solid var(--line); border-radius:10px; padding:10px 12px; margin-top:6px;
         font-size:12px; color:var(--ink2);}
.pj-run .q {color:var(--ink); font-weight:600; font-size:13px; margin-bottom:6px;}
.pj-run .l {display:grid; grid-template-columns:64px 1fr; gap:8px; padding:2px 0; overflow-wrap:anywhere;}
.pj-run .l span:first-child {color:var(--muted); font-variant-numeric:tabular-nums;}
.af-ms {font-family:'Material Symbols Rounded'; font-weight:normal; font-style:normal; font-size:22px; line-height:1;
        letter-spacing:normal; text-transform:none; display:inline-block; white-space:nowrap; direction:ltr;
        -webkit-font-feature-settings:'liga'; font-feature-settings:'liga'; -webkit-font-smoothing:antialiased;}
.ag-card {background:var(--card); border:1px solid var(--line); border-radius:12px; box-shadow:var(--shadow);
           padding:18px 22px; margin-bottom:14px; color:var(--ink);}
.ag-card h4 {margin:0 0 12px; font-size:16px; color:var(--ink); padding:0;}
.ag-note {color:var(--muted); font-size:12.5px; margin-top:3px;}
.ag-line {display:grid; grid-template-columns:96px 26px 1fr; gap:8px; align-items:center; padding:7px 0; font-size:14.5px;
          border-bottom:1px solid var(--line2);}
.ag-line:last-child {border-bottom:none;}
.ag-line .t {color:var(--muted); font-variant-numeric:tabular-nums;}
.ag-badge {font-size:12px; font-weight:700; padding:3px 10px; border-radius:999px; color:var(--c);
           border:1px solid var(--c); background:color-mix(in srgb, var(--c) 10%, white); white-space:nowrap;}
.wf-row {display:grid; grid-template-columns:34px minmax(190px, 1.1fr) 104px minmax(0, 2.4fr) 70px; gap:10px;
         align-items:start; padding:9px 0; border-bottom:1px solid var(--line2); font-size:13.5px;}
.wf-row:last-child {border-bottom:none;}
.wf-n {width:30px; height:30px; border-radius:50%; display:flex; align-items:center; justify-content:center;
       background:color-mix(in srgb, var(--c) 12%, white); border:1px solid var(--c);}
.wf-name b {color:var(--ink); font-size:14px;} .wf-name div {color:var(--muted); font-size:12px; line-height:1.35;}
.wf-out {color:var(--ink2); line-height:1.4; overflow-wrap:anywhere;} .wf-out .u {color:var(--muted); font-size:11.5px;}
.wf-sec {color:var(--muted); font-size:12px; text-align:right; font-variant-numeric:tabular-nums; padding-top:4px;}
.wf-par {border-left:3px solid #7C3AED; padding-left:10px; margin:2px 0 2px -13px;}
.wf-par-h {font-size:11px; font-weight:700; letter-spacing:.06em; text-transform:uppercase; color:#7C3AED;
           margin:8px 0 0 0;}
.ia-card {border:1px solid var(--line); border-radius:14px; background:var(--card); padding:14px 18px 10px;
           margin:4px 0 6px;}
.ia-cap {color:var(--muted); font-size:13px; margin:0 0 4px;}
.ia-p {border-bottom:1px solid var(--line2);} .ia-p:last-of-type {border-bottom:none;}
.ia-p > summary {list-style:none; cursor:pointer; display:grid; grid-template-columns:46px 1fr auto 70px 22px;
                 gap:12px; align-items:center; padding:14px 0;}
.ia-p > summary::-webkit-details-marker {display:none;}
.ia-num {font-size:13px; font-weight:700; color:var(--ink2); background:var(--line2); border-radius:999px;
         padding:5px 0; text-align:center;}
.ia-t {font-size:17px; font-weight:700; color:var(--ink); line-height:1.25;}
.ia-s {font-size:13.5px; color:var(--muted); margin-top:2px;}
.ia-sec {color:var(--muted); font-size:12px; text-align:right; font-variant-numeric:tabular-nums;}
.ia-chev {color:var(--muted); font-size:18px; transition:transform .15s;} .ia-p[open] .ia-chev {transform:rotate(180deg);}
.ia-body {padding:0 0 12px 58px;}
.ia-k {display:grid; grid-template-columns:minmax(170px, .9fr) 96px 64px minmax(0, 2.4fr); gap:10px; padding:9px 0;
       border-top:1px dashed var(--line2); font-size:13.5px; align-items:start;}
.ia-k b {color:var(--ink);} .ia-k .u {color:var(--muted); font-size:12px;}
.ia-ev {grid-column:1 / -1; margin:2px 0 0; padding-left:16px; color:var(--ink2); font-size:12.5px; line-height:1.45;}
.ia-ev li {overflow-wrap:anywhere;}
.ia-dec {margin:8px 0 0; padding:8px 12px; border-radius:10px; background:var(--line2); font-size:13px;}
.ia-dec ul {margin:4px 0 0; padding-left:18px;}
.ia-foot {color:var(--muted); font-size:12.5px; padding:8px 0 2px; border-top:1px solid var(--line2);}
.ag-who {font-size:11px; font-weight:700; color:var(--c); background:color-mix(in srgb, var(--c) 10%, white);
         border:1px solid color-mix(in srgb, var(--c) 40%, white); border-radius:6px; padding:1px 6px; margin-right:6px;
         white-space:nowrap;}
[class*="st-key-rcafile"] {gap:2px; margin-top:6px;}
[class*="st-key-rcafile"] button {width:auto !important; min-width:300px; max-width:460px; justify-content:flex-start;
    gap:12px; padding:14px 18px; border-radius:12px; background:var(--card); border:1px solid var(--line); color:var(--ink);
    font-weight:600; box-shadow:var(--shadow); transition:all .15s ease;}
[class*="st-key-rcafile"] button:hover {border-color:var(--blue); background:#EFF4FF; color:var(--ink);}
[class*="st-key-rcafile"] button span[data-testid="stIconMaterial"] {color:var(--crit); font-size:30px;}
.rca-meta {font-size:12px; color:var(--muted); margin:0 0 4px 4px;}
.pj-sub {font-size:12px; font-weight:700; letter-spacing:.08em; text-transform:uppercase; color:var(--blue);
         margin:14px 0 6px;}
</style>""", unsafe_allow_html=True)

_DIALOG = getattr(st, "dialog", None) or getattr(st, "experimental_dialog", None)


def pop_dialog(title):
    """st.dialog when this Streamlit has it; otherwise the same content in a framed box on the page."""
    def deco(fn):
        if _DIALOG is None:
            def inline(*args):
                with st.container(border=True):
                    fn(*args)
            return inline
        for kw in ({"width": "large", "on_dismiss": "rerun"}, {"width": "large"}, {}):
            try:
                return _DIALOG(title, **kw)(fn)
            except TypeError:                   # older Streamlit: no on_dismiss / width
                continue
    return deco


def pj_time(t):
    """'10:16:51' over '28-Oct' (IST)."""
    if t is None:
        return "<div class='pj-tm'>-</div>"
    return f"<div class='pj-tm'>{ist(t, '%H:%M:%S')}<span>{ist(t, '%d-%b')}</span></div>"


def pj_timeline(items):
    """items: dicts with t, src, title, detail, via, tag. Sorted by time; the vertical story of the record."""
    items = sorted([x for x in items if x.get("t")], key=lambda x: x["t"])
    rows = []
    for x in items:
        c = PJ_COLORS.get(x["src"], GREY)
        rows.append(f"<div class='pj-it'>{pj_time(x['t'])}<div class='pj-rail'><div class='pj-dot' style='--c:{c}'>"
                    f"</div></div><div class='pj-body'><span class='pj-src' style='--c:{c}'>{esc(x['src'])}</span>"
                    f"<span class='pj-ti'>{esc(x['title'])}</span>"
                    + (f"<span class='pj-tag'>{esc(x['tag'])}</span>" if x.get("tag") else "")
                    + (f"<div class='pj-d'>{esc(x['detail'])}</div>" if x.get("detail") else "")
                    + (f"<div class='pj-via'>{x['via']}</div>" if x.get("via") else "") + "</div></div>")
    st.markdown("<div class='pj-tl'>" + "".join(rows) + "</div>" if rows else
                "<div class='muted'>No timed events found.</div>", unsafe_allow_html=True)


def pj_via(src_to_kafka, topic, happened, received):
    hop = journey.kafka_hop(happened, received)
    return (f"→ {esc(src_to_kafka)} → Kafka <b>{esc(topic)}</b> → operational store"
            + (f" · {esc(hop)} ({ist(received, '%H:%M:%S')})" if hop else ""))


def pj_steps(steps):
    """The AI's reads as numbered cards: (source, what, from where, result html)."""
    st.markdown("<div class='pj-steps'>" + "".join(
        f"<div class='pj-step'><div class='n' style='--c:{PJ_COLORS.get(src, GREY)}'></div><div><div class='w'>"
        f"{esc(what)}</div><div class='f'>{esc(where)}</div><div class='r'>{result}</div></div></div>"
        for src, what, where, result in steps) + "</div>", unsafe_allow_html=True)


def pj_ai_activity(keys, label):
    """What the AI really did with this record: its latest answers from the demo log, and AI insights."""
    st.markdown("<div class='pj-sub'>What the AI did with this " + esc(label) + " (from the live AI log)</div>",
                unsafe_allow_html=True)
    runs = journey.ai_runs(keys)
    if not runs:
        st.markdown(f"<div class='muted'>The AI has not been asked about this {esc(label)} yet in this demo. Use the "
                    f"button below and the steps will appear here.</div>", unsafe_allow_html=True)
    for r in runs:
        lines = "".join(f"<div class='l'><span>{t.strftime('%H:%M:%S')}</span><span>{esc(s)}</span></div>"
                        for t, s in r["steps"])
        done = (f"<div class='l'><span>{r['done'][0].strftime('%H:%M:%S')}</span><span><b>{esc(r['done'][1])}</b>"
                f"</span></div>" if r["done"] else "<div class='l'><span></span><span>still answering...</span></div>")
        st.markdown(f"<div class='pj-run'><div class='q'>{r['start'].strftime('%d-%b %H:%M:%S')} IST · "
                    f"{esc(r['question'])}</div>{lines}{done}</div>", unsafe_allow_html=True)
    hit = journey.in_insights(agent.INSIGHTS, keys)
    if hit:
        x, at = hit
        st.markdown(f"<div class='pj-run'><div class='q'>Included in the latest AI insights"
                    f"{' (' + ist(at, '%H:%M:%S') + ' IST)' if at else ''} as issue {x['n']}</div>"
                    f"{esc(x['title'])}</div>", unsafe_allow_html=True)


def pj_ask(question, key):
    """Send a question to the AI Assistant tab, where the AI's steps appear live."""
    if st.button("Ask the AI about this now", type="primary", icon=":material/smart_toy:", key=key,
                 disabled=st.session_state.get("ai_busy", False), use_container_width=True):
        st.session_state["pending_q"] = question
        st.session_state["ai_busy"] = True
        go_to("AI Assistant")


@st.cache_resource(show_spinner=False)
def ai_jobs():
    """AI answers and RCA documents made from the pop-ups: {job key: job}. Each job runs in a background thread, so
    page changes and the dashboard's auto-refresh never interrupt the model; the result stays until a restart."""
    return {}


def _run_job(job, work):
    def run():
        try:
            work(job)
            job["status"] = "done"
        except Exception as e:                  # noqa: BLE001 - shown in the pop-up, never a traceback
            job.update(status="error", error=f"{type(e).__name__}: {e}")
        job["seconds"] = round(time.time() - job["started"], 1)
    threading.Thread(target=run, daemon=True).start()


def pop_step(text):
    """How an AI step is worded in the pop-up (no model names, no 'writing the answer')."""
    text = str(text)
    if text == "Writing the answer" or text.lower().startswith("generating evidence"):
        return "Generating the evidence-based diagnosis and resolution steps"
    if text.startswith("Deciding what to check next"):
        return "Deciding which data to check next"
    if " on the Ollama server is writing the summary" in text:
        return "Generating the RCA summary, impact and preventive actions from these facts"
    return text.replace(f"Model {agent.MODEL} ", "The AI ").replace(f"{agent.MODEL} ", "the AI ")


def start_ai_job(key, question, lookup):
    """The AI's answer to one question (agent.run: reads the data, then llama3.2 writes)."""
    job = {"status": "running", "steps": [], "answer": "", "sources": [], "meta": {}, "error": "",
           "started": time.time(), "question": question}
    ai_jobs()[key] = job
    snapshot = get_snapshot()

    def work(j):
        for kind, value in agent.run(question, [], snapshot, lookup):
            if kind == "step":
                j["steps"].append((analytics.now_utc(), pop_step(value)))
            elif kind == "token":
                j["answer"] += value
            elif kind == "sources":
                j["sources"] = value
            elif kind == "meta":
                j["meta"] = value
    _run_job(job, work)


def start_rca_job(key, order, lookup):
    """The RCA document of one failed order (rca.py: facts by code, narrative by llama3.2, PDF)."""
    job = {"status": "running", "steps": [], "error": "", "started": time.time(), "rca": None, "pdf": None, "err": ""}
    ai_jobs()[key] = job
    snapshot = get_snapshot()

    def work(j):
        agent.trace(f"Question received: generate the RCA document for order {order['orderId'][:8]}")
        r = rca.build(order, snapshot, lookup, progress=lambda t: j["steps"].append((analytics.now_utc(), pop_step(t))))
        j["pdf"], j["err"] = make_pdf(r)
        j["rca"] = r
        agent.trace(f"Answer ready: RCA document {r['id']} (model {agent.MODEL})")
    _run_job(job, work)


def order_lookup(order_id):
    """Splunk logs for the AI: this order's logs fetched once here (cached), others searched when needed."""
    logs = cached_logs(order_id) if order_id else None
    return lambda oid: logs if oid == order_id and logs is not None else splunk_client.order_logs(oid)


def pj_job_steps(job, label):
    if job["steps"]:
        with st.expander(f"{label} ({len(job['steps'])} steps)", expanded=job["status"] == "running"):
            st.markdown("<div class='pj-run'>" + "".join(f"<div class='l'><span>{ist(t, '%H:%M:%S')}</span>"
                                                         f"<span>{esc(x)}</span></div>" for t, x in job["steps"])
                        + "</div>", unsafe_allow_html=True)


def pj_ai_assist(job_key, question, kind, rca=False, note=""):
    """AI Diagnosis page: the result PREPARED IN ADVANCE by the AI agent (ai_agent.py, part T7) - it works on its own
    as soon as an order fails or an alert opens, so the answer (and for a failed order the RCA document) is normally
    ready before anyone opens this page. Only read from the store here: opening the page never waits for the model."""
    r = event_store.ai_get(job_key)
    if r is None:                                 # not reached by the agent yet (e.g. failed seconds ago): ask it first
        event_store.ai_request(job_key, kind, question)
        r = event_store.ai_get(job_key)
    st.markdown("<div class='pj-sub'>Diagnosis and resolution</div>", unsafe_allow_html=True)
    if note:
        st.markdown(f"<div class='muted'>{note}</div>", unsafe_allow_html=True)
    st.markdown(f"<div class='muted'>Question the AI agent answered: {esc(r.get('question') or question)}</div>",
                unsafe_allow_html=True)
    status = r["status"]
    if status == "queued" and not r.get("requested"):   # someone is looking at it: the AI agent takes it next
        event_store.ai_save(job_key, requested=1)
    if status == "queued":
        if (r.get("meta") or {}).get("note") == "incident":
            st.info("Waiting for the ServiceNow incident of this order - it normally arrives a few seconds after the "
                    "failure - so the AI analysis and the RCA document include it. This page updates by itself.",
                    icon=":material/schedule:")
        elif (r.get("meta") or {}).get("note") == "learning":
            st.info("The AI agent is learning this type of error right now - the first time it is seen, it takes a few "
                    "minutes on this AI server. After that, every record with this error is answered at once. This "
                    "page updates by itself.", icon=":material/psychology:")
        else:
            st.info("The AI agent is preparing this - it is ready in a few seconds. This page updates by itself.",
                    icon=":material/schedule:")
    elif status == "running":
        started = analytics.parse_utc(r["started_at"])
        secs = (analytics.now_utc() - started).total_seconds() if started else 0
        st.info(f"The AI agent is preparing this right now ({secs:.0f} s) - the steps appear below.",
                icon=":material/hourglass_top:")
    elif status == "error":
        st.error(f"The AI agent could not prepare this ({r.get('error')}). It tries again by itself in a few "
                 f"minutes, or press 'Ask the AI again'.")
    elif status == "skipped":
        st.info(r.get("error") or "No AI analysis is needed for this record any more.")
    steps = [(analytics.parse_utc(t), x) for t, x in (r.get("steps") or [])]
    if steps:
        with st.expander(f"How the AI agent worked ({len(steps)} steps)", expanded=status == "running"):
            st.markdown("<div class='pj-run'>" + "".join(f"<div class='l'><span>{ist(t, '%H:%M:%S')}</span>"
                                                         f"<span>{esc(x)}</span></div>" for t, x in steps)
                        + "</div>", unsafe_allow_html=True)
    answer = r.get("answer") or ""
    if kind == "order" and answer and ai_agent.saved_snow_line(answer):
        # the ServiceNow line is always the LIVE one - the same incidents as page 1 of the pop-up
        _s = get_snapshot()
        _oid = job_key.split(":", 1)[1]
        live = ai_agent.snow_line(analytics.incidents_for(
            next((x for x in _s["orders"] if x["orderId"] == _oid), _oid), _s["incidents"]))
        if ai_agent.snow_key(live) != ai_agent.snow_key(ai_agent.saved_snow_line(answer)):
            m = r.get("meta") or {}
            auto = m.get("mode") == "legacy" or bool(m.get("rca_inputs"))
            st.markdown("<div class='muted'>The ServiceNow incident was raised or updated after this analysis. The "
                        "ServiceNow line below is live; " + ("the AI agent updates the RCA document in a few seconds "
                        "(no new AI call)." if auto else "press 'Ask the AI again' to include it in the RCA "
                        "document.") + "</div>", unsafe_allow_html=True)
        answer = ai_agent.SNOW_LINE.sub(lambda _m: live, answer, count=1)
    if answer:
        with st.container(border=True):
            st.markdown(answer + (" ▌" if status == "running" else ""))
        show_sources(r.get("sources"))
        if kind == "order":
            evidence_panel(r)
    if rca and status == "done" and r.get("rca_id"):     # the RCA document, handed over like a file in a chat
        if r.get("rca_pdf"):
            pdf = bytes(r["rca_pdf"])
            with st.container(key="rcafile_" + re.sub(r"[^A-Za-z0-9]", "", job_key)):
                st.download_button(f"{r['rca_id']}.pdf", pdf, file_name=f"{r['rca_id']}.pdf", mime="application/pdf",
                                   icon=":material/picture_as_pdf:", key=job_key + "_dl",
                                   help="Click to download the RCA document (PDF)")
                st.markdown(f"<div class='rca-meta'>RCA document · PDF · {max(1, len(pdf) // 1024)} KB · prepared by the "
                            f"AI agent · click to download</div>", unsafe_allow_html=True)
        elif r.get("rca_error"):
            st.warning(r["rca_error"])
        if r.get("rca_md"):
            with st.expander("Preview the RCA document"):
                st.markdown(r["rca_md"])
    if status in ("done", "error", "skipped"):
        if st.button("Ask the AI again", icon=":material/refresh:", key=job_key + "_again"):
            event_store.ai_request(job_key, kind, question, again=True)
            _rerun_popup()
    else:                                        # follow the agent's work until it is ready
        if st.button("Refresh", icon=":material/sync:", key=job_key + "_refresh"):
            _rerun_popup()
        time.sleep(1.0)                          # short wait: a click on Next / Previous is handled right after it,
        _rerun_popup()                           # so this page never stays on screen after leaving it


def agent_stage_view(r, expanded=None):
    """27-Nov: how the 6 parent agents investigated the order (Analysis page of the order pop-up). One row per parent
    agent (number, stage title, its specialists); a click opens it: each specialist's status, time, retries, result and
    evidence lines, and - for the Decision agent - the policy decisions with the rule that fired. Read only, from the
    saved flow. expanded=True opens every row (default: only a parent that is still running)."""
    flow = (r.get("meta") or {}).get("flow") or {}
    parents = flow.get("parents") or []
    if not parents:
        return
    agents = {a.get("id"): a for a in flow.get("agents") or []}
    retries = {}
    for e in flow.get("events") or []:
        if e.get("kind") == "retry":
            retries[e.get("agent")] = retries.get(e.get("agent"), 0) + 1
    dec = ((r.get("meta") or {}).get("findings") or {}).get("decision") or {}

    def secs(x):
        v = x.get("seconds")
        return f"{v:.1f} s" if isinstance(v, (int, float)) and v else ""

    def badge(status):
        return f"<span class='ag-badge' style='--c:{WF_STATUS.get(status, GREY)}'>{esc(status or 'Pending')}</span>"

    def plain(t):                                    # results only - not how the system decides internally
        return (t or "").replace(" · checkpoint 2: ", " · ").replace(" (checkpoint 2)", "")

    rows = []
    for n, p in enumerate(parents, 1):
        pid = p.get("id")
        kids = p.get("children") or []
        title = wf_registry.STAGE_TITLE.get(pid, p.get("name"))
        sub = wf_registry.STAGE_SUB.get(pid) or " · ".join(wf_registry.short(a) for a in kids)
        body = []
        for a in kids:
            x = agents.get(a) or {}
            rt = retries.get(a)
            ev = [plain(d) for d in (x.get("detail") or []) if d and not d.startswith("Checkpoint ")][:6]
            body.append(
                f"<div class='ia-k'><div><b>{esc(x.get('name') or a)}</b></div>"
                f"<div>{badge(x.get('status'))}</div><div class='ia-sec'>{secs(x)}"
                + (f"<div class='u'>{rt} retr{'y' if rt == 1 else 'ies'}</div>" if rt else "")
                + f"</div><div>{esc(plain(x.get('output')))}"
                + (f"<div class='u'>Gap: {esc(x['gap'])}</div>" if x.get("gap") else "") + "</div>"
                + ("<ul class='ia-ev'>" + "".join(f"<li>{esc(agent._clip(d, 260))}</li>" for d in ev) + "</ul>"
                   if ev else "") + "</div>")
        if pid == "decision_agent" and (dec.get("plan_rules") or dec.get("rules")):
            items = list(dec.get("plan_rules") or []) + list(dec.get("rules") or [])
            body.append("<div class='ia-dec'><b>Decisions</b><ul>"
                        + "".join(f"<li>{esc(x)}</li>" for x in items) + "</ul></div>")
        is_open = p.get("status") == "Running" if expanded is None else expanded
        rows.append(f"<details class='ia-p'{' open' if is_open else ''}><summary>"
                    f"<span class='ia-num'>{n:02d}</span><span><div class='ia-t'>{esc(title)}</div>"
                    f"<div class='ia-s'>{esc(sub)}</div></span>{badge(p.get('status'))}"
                    f"<span class='ia-sec'>{secs(p)}</span><span class='ia-chev'>&#8964;</span></summary>"
                    f"<div class='ia-body'>{''.join(body)}</div></details>")
    head = ""
    if dec.get("label"):
        c = AMBER if dec.get("rca_mode") in ("unknown", "insufficient") else GREEN
        head = (f"<div style='margin:0 0 6px'><span class='ag-badge' style='--c:{c}'>{esc(dec['label'])}</span> "
                f"<span class='ia-s'>&nbsp;{esc(dec.get('mode_text') or '')}</span></div>")
    st.markdown("<div class='ia-card'><div class='ia-cap'>Order investigation workflow</div>" + head + "".join(rows)
                + "<div class='ia-foot'>Each parent agent opens to show its specialist agents: status, time, result, "
                  "evidence, retries and decisions.</div></div>", unsafe_allow_html=True)


def no_order_incidents_box():
    """4-Dec: open ServiceNow incidents for which no failed IO order was found (the incident's error matches no failed
    order, or it has no short description). The agents start from a failed order, so these are not investigated."""
    s = get_snapshot()
    opens = [i for i in s["incidents"] if i["open"]]
    found = incident_match.orders_by_incident(opens, s["orders"])
    rows = [i for i in opens if not found.get(i["number"])]
    with st.expander(f"Open incidents with no failed IO order · {len(rows)}"):
        if not rows:
            st.caption("Every open incident has a failed IO order with its error.")
            return
        st.markdown("".join(
            "<div style='display:flex;gap:10px;align-items:baseline;padding:6px 0;border-bottom:1px solid #EEF0F4'>"
            "<span style='flex:0 0 auto;font-size:11px;font-weight:700;color:#B45309;background:#FEF3C7;"
            "border-radius:6px;padding:2px 8px'>"
            f"{'NO DETAILS' if not (i.get('short_description') or '').strip() else 'NO FAILED ORDER'}</span>"
            f"<span style='flex:1 1 auto'><b>{esc(i['number'])}</b> · {esc(i.get('priority') or '-')} · "
            f"{esc(i.get('state') or '-')} · "
            + (esc((i.get('short_description') or '')[:120]) if (i.get('short_description') or '').strip() else
               "<i>no short description – the agents cannot tell which error it is for</i>")
            + "</span></div>" for i in rows[:15]), unsafe_allow_html=True)
        st.caption("The agents investigate failed IO orders: an incident is used when a failed order has the same "
                   "error as its short description. These incidents have none, so nothing is investigated or updated "
                   "for them. Open one on the ServiceNow Incidents page (Show: Open – no failed order found).")


def platform_health_box():
    """27-Nov: platform health of the AI agent (read only, platform_health.py). Collapsed, at the end of the page."""
    try:
        import platform_health
        h = _health()
    except Exception as e:                                   # noqa: BLE001 - never break the page
        st.caption(f"Platform health not available ({type(e).__name__})")
        return
    colour = {platform_health.GREEN: GREEN, platform_health.AMBER: AMBER, platform_health.RED: RED,
              platform_health.GREY: GREY}
    worst = next((lv for lv in (platform_health.RED, platform_health.AMBER) if any(x[2] == lv for x in h["rows"])),
                 platform_health.GREEN)
    with st.expander(f"Platform health (last hour) · {worst.upper() if worst != platform_health.GREEN else 'OK'}"):
        st.markdown("".join(f"<div class='ag-line'><span class='ag-badge' style='--c:{colour[lv]}'>"
                            f"{esc('OK' if lv == platform_health.GREEN else lv)}</span><span><b>{esc(k)}</b> · "
                            f"{esc(v)}</span></div>" for k, v, lv in h["rows"]), unsafe_allow_html=True)
        st.caption(f"Measured {ist(h['measured_at'], '%H:%M:%S')} IST from the saved investigations - no AI call. "
                   f"Thresholds are in platform_health.py.")


@st.cache_data(ttl=30, show_spinner=False)
def _health():
    import platform_health
    return platform_health.collect()


EVIDENCE_TOOLS = {"search_splunk_logs": "Splunk", "get_source_code": "GitHub (source code)",
                  "find_historical_cases": "History (not evidence for this order)", "get_order_history": "Order history",
                  "get_servicenow_incidents": "ServiceNow", "search_sop_knowledge": "SOP",
                  "find_similar_failures": "Similar failures",
                  "find_historical_incidents": "History - past ServiceNow incidents (mock, not evidence for this order)",
                  "ticket_executor": "Task Executor (runbook checks)"}


def evidence_panel(r):
    """The evidence the AI agent collected (E1, E2 ...) - the actual Splunk lines and source code it cited, so an
    engineer can check every statement. Read only, from the saved result."""
    ev = (((r.get("meta") or {}).get("rca_inputs") or {}).get("evidence")) or []
    if not ev:
        return
    code = ((r.get("meta") or {}).get("rca_inputs") or {}).get("code") or {}
    with st.expander(f"Supporting evidence ({len(ev)} items - Splunk, source code, history)"):
        if code.get("version_note"):
            st.markdown(f"<div class='muted'>Source code: {esc(code.get('repo') or '')} - "
                        f"{esc(code['version_note'])}</div>", unsafe_allow_html=True)
        for x in ev:
            text = str(x.get("text") or "")
            head, _, body = text.partition("\n")
            st.markdown(f"**{esc(x.get('id'))}** · {esc(EVIDENCE_TOOLS.get(x.get('tool'), x.get('tool') or ''))} · "
                        f"<span class='muted'>{esc(x.get('source'))}</span><br>{esc(head)}", unsafe_allow_html=True)
            if body:
                lang = "properties" if head.startswith("CONFIG") else "diff" if head.startswith("COMMIT") else "java"
                st.code(body, language=lang)
        links = [f for f in code.get("findings") or [] if f.get("url") and f["kind"] in ("code", "search", "config")]
        if links:
            st.markdown("Open in GitHub: " + " · ".join(f"[{esc(f['path'].rsplit('/', 1)[-1])}"
                                                          + (f" L{f['start']}-{f['end']}" if f.get("start") else "")
                                                          + f"]({f['url']})" for f in links))


def _rerun_popup():
    """Redraw only the pop-up (not the whole dashboard). Outside a pop-up rerun nothing - a click updates it."""
    try:
        st.rerun(scope="fragment")
    except StreamlitAPIException:
        pass


def _pj_go(page):
    st.session_state["pj_page"] = page


def make_pdf(r):
    """The RCA as PDF bytes, or (None, reason) - the dashboard never shows a traceback."""
    try:
        return rca.to_pdf(r), ""
    except ImportError:
        return None, "The PDF needs the reportlab package: run  pip install reportlab  and restart the dashboard."
    except Exception as e:                      # noqa: BLE001
        return None, f"The PDF could not be built ({type(e).__name__}: {e})."


def rca_download(r, pdf, err, key):
    if pdf:
        st.download_button(f"Download {r['id']}.pdf", pdf, file_name=f"{r['id']}.pdf", mime="application/pdf",
                           icon=":material/download:", key=key, use_container_width=True, type="primary")
    elif err:
        st.warning(err)


def pj_done(title, text):
    """Shown instead of the AI button when there is nothing to analyse (no LLM call)."""
    st.markdown(f"<div class='pj-card' style='--c:{GREEN};margin-top:10px'><div class='h'>{esc(title)}</div>"
                f"<div class='b'>{esc(text)}</div></div>", unsafe_allow_html=True)


def pj_rca(o, key):
    """Generate the RCA document of a failed order (rca.py) inside the pop-up, then offer the PDF."""
    if o["status"] != "ERROR":
        return
    docs = st.session_state.setdefault("rca_docs", {})
    if st.button("Generate RCA document (PDF)", icon=":material/description:", key=key, use_container_width=True,
                 disabled=st.session_state.get("ai_busy", False)):
        with st.status("Generating the RCA document ...", expanded=True) as box:
            agent.trace(f"Question received: generate the RCA document for order {o['orderId'][:8]}")
            logs = cached_logs(o["orderId"])
            r = rca.build(o, get_snapshot(), lambda _oid: logs, progress=box.write)
            pdf, err = make_pdf(r)
            docs[o["orderId"]] = (r, pdf, err)
            agent.trace(f"Answer ready: RCA document {r['id']} (model {agent.MODEL})")
            box.update(label=f"RCA document {r['id']} ready", state="complete", expanded=False)
    if o["orderId"] in docs:
        r, pdf, err = docs[o["orderId"]]
        rca_download(r, pdf, err, key + "_dl")
        with st.expander(f"Preview {r['id']}"):
            st.markdown(rca.to_markdown(r))


def pj_nav(kind):
    """Arrows to slide between the pages, with the page names in between."""
    pages = PJ_PAGES[kind]
    page = min(st.session_state.get("pj_page", 0), len(pages) - 1)
    a, mid, b = st.columns([1, 6, 1], vertical_alignment="center")
    a.button("← Previous", key="pj_prev", disabled=page == 0, use_container_width=True,
             on_click=_pj_go, args=(page - 1,))
    b.button("Next →", key="pj_next", disabled=page == len(pages) - 1, use_container_width=True, type="primary",
             on_click=_pj_go, args=(page + 1,))
    mid.markdown("<div class='pj-nav'>" + "".join(
        f"<span class='{'on' if i == page else ''}'>{i + 1} · {esc(p)}</span>" for i, p in enumerate(pages))
        + "</div>", unsafe_allow_html=True)
    return page


def model_line():
    ai = source_status().get("AI") or {}
    ver = ai.get("version") if ai.get("version") not in (None, "-") else ""
    return f"{agent.MODEL} on the Ollama server" + (f" {ver}" if ver else "")


def pj_head(eyebrow, ident, pills, meta):
    st.markdown(f"<div class='pj-head'><div class='pj-eye'>{esc(eyebrow)}</div><div class='pj-id'>{esc(ident)}</div>"
                + "".join(f"<span class='pj-pill' style='background:{c}'>{esc(t)}</span>" for t, c in pills)
                + "<div class='pj-meta'>" + "".join(f"<div><div class='k'>{esc(k)}</div><div class='v'>{esc(v)}</div>"
                                                    f"</div>" for k, v in meta) + "</div></div>",
                unsafe_allow_html=True)


def pj_cards(cards):
    st.markdown("<div class='pj-cards'>" + "".join(
        f"<div class='pj-card' style='--c:{c}'><div class='h'>{esc(h)}</div><div class='b'>{body}</div></div>"
        for h, c, body in cards) + "</div>", unsafe_allow_html=True)


def sop_card(error):
    if not error:
        return ("SOP", PJ_COLORS["SOP"], "<span class='m'>No error - nothing to resolve.</span>")
    sop = sop_knowledge.match(error)
    if sop:
        return ("SOP match", PJ_COLORS["SOP"],
                f"<b>SOP-{esc(sop['key'])}</b> · {esc(sop['category'])}<br><span class='m'>The approved root cause and "
                f"complete resolution steps are on page 3 (AI Diagnosis) and in the RCA document.</span>")
    return ("SOP match", AMBER, f"<b>{esc(agent.NO_SOP_TITLE)}</b><br><span class='m'>No verified troubleshooting or "
                                f"resolution steps are available. Refer the issue to the appropriate support team."
                                f"</span>")


def failure_card(logs, src):
    fp = splunk_client.failure_point(logs)
    where = "Splunk (index=main)" if str(src).startswith("Splunk (") else "local copy - Splunk not reachable"
    if fp:
        body = (f"<b>{esc(fp.get('service'))} / {esc(fp.get('operation'))}</b><br>{esc(fp.get('errorCode', ''))} "
                f"<span class='m'>{esc(fp.get('exception', ''))}</span>")
    elif logs:
        body = "No failure in the logs of this order."
    else:
        body = "<span class='m'>No log lines found for this order.</span>"
    return ("Failure point · Splunk", PJ_COLORS["Splunk"],
            body + f"<br><span class='m'>{len(logs)} log lines · {esc(where)}</span>")


def splunk_items(logs, src):
    """The order's first log line and its failure line, as journey events."""
    if not logs:
        return []
    live = str(src).startswith("Splunk (")
    tag = "" if live else "local copy"
    first = logs[0]
    out = [{"t": analytics.parse_utc(first.get("timestamp")), "src": "Splunk", "tag": tag,
            "title": f"Logs start: {first.get('service')} / {first.get('operation')}",
            "detail": f"{len(logs)} service-by-service log lines for this order"
                      + (" in Splunk index=main" if live else " (local copy)")}]
    fp = splunk_client.failure_point(logs)
    if fp:
        out.append({"t": analytics.parse_utc(fp.get("timestamp")), "src": "Splunk", "tag": tag,
                    "title": f"Failure logged at {fp.get('service')} / {fp.get('operation')}",
                    "detail": f"{fp.get('errorCode', '')} {fp.get('exception', '')}".strip()})
    return out


def failed_orders_text(orders, i):
    """Incidents table: the failed IO orders with this incident's error (4-Dec: found by the error, no id)."""
    if orders:
        return (f"{len(orders)} failed order(s): " + ", ".join(esc(o["orderId"][:8]) for o in orders[:3])
                + (" …" if len(orders) > 3 else ""))
    if not i.get("open"):
        return ""
    return ("<span style='color:#B45309'>no short description – error unknown</span>"
            if not (i.get("short_description") or "").strip() else
            "<span style='color:#B45309'>no failed order found with this error</span>")


def incident_items(i, linked_text):
    """The incident's versions (New -> In Progress ...)."""
    out = []
    for k, v in enumerate(journey.incident_versions(i["number"])):
        out.append({"t": v["t"], "src": "ServiceNow",
                    "title": f"{i['number']} {v['state']} ({v['priority']})"
                             + (f" - {v['assigned_to']}" if v.get("assigned_to") else ""),
                    "detail": (linked_text + " · " if k == 0 and linked_text else "") + (v.get("short_description") or ""),
                    "flow": ("ServiceNow producer", "servicenow-incidents", v["received"])})
    return out


def pj_flow(items, splunk=None):
    """Analysis page: how each record of the tracker reached this dashboard - source system -> its producer -> Kafka
    topic -> Kafka consumer -> operational store (SQLite), with the real times. Splunk logs are not sent through
    Kafka: they are searched live in Splunk."""
    rows = []
    for x in sorted([x for x in items if x.get("flow") and x.get("t")], key=lambda x: x["t"]):
        producer, topic, received = x["flow"]
        hop = journey.kafka_hop(x["t"], received)
        c = PJ_COLORS.get(x["src"], GREY)
        rows.append(f"<div class='pj-it'>{pj_time(x['t'])}<div class='pj-rail'><div class='pj-dot' style='--c:{c}'>"
                    f"</div></div><div class='pj-body'><span class='pj-src' style='--c:{c}'>{esc(x['src'])}</span>"
                    f"<span class='pj-ti'>{esc(x['title'])}</span><div class='pj-via'>→ {esc(producer)} → Kafka "
                    f"<b>{esc(topic)}</b> → Kafka consumer → operational store (SQLite)"
                    + (f" · {esc(hop)} ({ist(received, '%H:%M:%S')})" if hop else "") + "</div></div></div>")
    if splunk:
        rows.append(f"<div class='pj-it'>{pj_time(None)}<div class='pj-rail'><div class='pj-dot' "
                    f"style='--c:{PJ_COLORS['Splunk']}'></div></div><div class='pj-body'><span class='pj-src' "
                    f"style='--c:{PJ_COLORS['Splunk']}'>Splunk</span><span class='pj-ti'>Order logs</span>"
                    f"<div class='pj-via'>{splunk}</div></div></div>")
    st.markdown("<div class='pj-sub'>How the data reached the dashboard</div>"
                "<div class='pj-tl'>" + "".join(rows) + "</div>" if rows else "", unsafe_allow_html=True)


def alert_item(a, tag=""):
    return {"t": a["first_seen"], "src": "AppDynamics", "tag": tag,
            "title": f"Alert {a['alert_id']} {a['severity']} on {a['tier']}" + (" (closed "
                     + ist(a['last_update'], '%H:%M:%S') + ")" if a["state"] == "CLOSED" else " (still open)"),
            "detail": appd_text(a)}


# ---------------------------------------------------------------- IO order
@pop_dialog("IO order")
def order_popup(order_id):
    s = get_snapshot()
    o = next((x for x in s["orders"] if x["orderId"] == order_id), None)
    if not o:
        st.warning("This order is no longer in the data.")
        return
    page = pj_nav("order")
    with st.empty().container(key=f"pj_body_order_{page}"):   # a new box per page: leaving a page clears it at once
        recs = journey.order_records(order_id)
        with st.spinner("Searching Splunk for this order's logs ..."):
            logs, src = cached_logs(order_id)
        incs = analytics.incidents_for(o, s["incidents"])
        path = " → ".join(h["status"] for h in o["history"])

        if page == 0:
            dur = (o["last_update"] - o["first_seen"]).total_seconds() if o["first_seen"] and o["last_update"] else None
            pj_head("IO order", o["orderId"], [(o["status"], STATUS_COLORS.get(o["status"], GREY))]
                    + ([("NEW", "#15803d")] if is_new(o["last_update"]) else []),
                    [("Order type", o["orderType"]), ("Stack", o["stack"]), ("CSI app", o["csiAppId"]),
                     ("Created (IST)", ist(o["first_seen"])), ("Last update (IST)", ist(o["last_update"])),
                     ("Duration", f"{dur:.0f} s" if dur is not None else "-"), ("Status path", path)])
            if o["last_error"]:
                st.markdown(f"<div class='pj-err'><b>Error</b> · {esc(o['last_error'])}</div>", unsafe_allow_html=True)
            inc_body = ("<br>".join(f"<b>{esc(i['number'])}</b> {esc(i['priority'])} · {esc(i['state'])} · "
                                    f"{esc(i['assigned_to'] or 'unassigned')}<br><span class='m'>"
                                    f"{esc(i.get('short_description') or '')}</span><br><span class='m'>"
                                    f"{esc(incident_match.how_text(i))}</span>" for i in incs)) if incs else \
                ("<span class='m'>No incident found for this order's error.</span>"
                 if o["status"] == "ERROR" else "<span class='m'>No incident - the order has not failed.</span>")
            pj_cards([failure_card(logs, src), sop_card(o["last_error"]),
                      ("ServiceNow incident", PJ_COLORS["ServiceNow"], inc_body)])
        elif page == 1:
            items = []
            for h in o["history"]:
                items.append({"t": h["created"], "src": "MongoDB",
                              "title": f"{h['status']} in IO (MongoDB io-order.orders, record {h['id']})",
                              "detail": h.get("message") or ""})
            items += splunk_items(logs, src)
            for i in incs:
                items += incident_items(i, "the open incident for this order's error")
            pj_timeline(items)
            st.caption("Times are when it happened in each system (IST). How each record reached the dashboard "
                       "(producer → Kafka → operational store) is shown on the Analysis page.")
        elif page == 3:
            fp = splunk_client.failure_point(logs)
            live = str(src).startswith("Splunk (")
            sop = sop_knowledge.match(o["last_error"]) if o["last_error"] else None
            failed = o["status"] == "ERROR"
            steps = [
                ("Store", "Reads the order's status history", "operational store · table io_orders · filled from Kafka "
                 "topic io-orders", f"{len(o['history'])} records: {esc(path)}"),
                ("Splunk", "Searches Splunk live for the order's logs" if live else "Reads the order's logs",
                 "Splunk index=main (live search)" if live else "local copy - Splunk not reachable right now",
                 f"<code>{esc(splunk_client.query_for(order_id))}</code> → {len(logs)} log lines"
                 + (f", failure at <b>{esc(fp.get('service'))} / {esc(fp.get('operation'))}</b> "
                    f"{esc(fp.get('errorCode', ''))}" if fp else "")),
                ("ServiceNow", "Looks for the open incident for this order's error", "operational store · table "
                 "servicenow_incidents · filled from Kafka topic servicenow-incidents · the error in the short "
                 "description",
                 ", ".join(f"<b>{esc(i['number'])}</b> ({esc(i['priority'])}, {esc(i['state'])}) · "
                           f"{esc(incident_match.how_text(i))}" for i in incs) if incs else
                 "No open ServiceNow incident has this order's error in its short description."),
            ]
            if failed:
                code = (fp or {}).get("errorCode") or next(iter(re.findall(r"\b[A-Z]{2,5}\d{3}\b", o["last_error"])), "")
                steps += [
                    ("Error", "Reads the error", "the order's ERROR record (MongoDB, via Kafka io-orders)",
                     f"<b>{esc(agent._clip(o['last_error'], 200))}</b>"
                     + (f"<br>error code {esc(code)}" if code else "") + f" · category {esc(o['error_category'] or '-')}"),
                    ("SOP", "Matches the error to the approved SOP", "SOP library (exact match on the error)",
                     f"<b>SOP-{esc(sop['key'])}</b> ({esc(sop['category'])}) matched · its root cause and resolution "
                     f"steps go into the AI answer" if sop else
                     f"<b>{esc(agent.NO_SOP_TITLE)}</b> → no troubleshooting steps; refer to the support team"),
                    ("AI", "The AI agent prepares the troubleshooting and resolution steps, with the RCA document, "
                     "in advance - as soon as the order fails", "AI Diagnosis page",
                     "evidence-based diagnosis from the facts above · numbers and IDs checked by code"),
                ]
            pj_steps(steps)
            by_id = {r["id"]: r for r in recs}
            flow = [{"t": h["created"], "src": "MongoDB", "title": f"{h['status']} (record {h['id']})",
                     "flow": ("MongoDB producer", "io-orders", by_id.get(h["id"], {}).get("received"))}
                    for h in o["history"]]
            for i in incs:
                flow += incident_items(i, "")
            pj_flow(flow, splunk=(f"searched live in Splunk index=main when the order is opened (not sent through "
                                  f"Kafka) · {len(logs)} log lines" if live else
                                  f"local copy of the logs - Splunk not reachable right now · {len(logs)} log lines"))
            if failed:                                   # 27-Nov: how the 6 agents investigated this order
                saved = event_store.ai_get("order:" + order_id)
                if saved and ((saved.get("meta") or {}).get("flow") or {}).get("parents"):
                    st.markdown("<div class='pj-sub'>How the AI agents investigated this order</div>",
                                unsafe_allow_html=True)
                    agent_stage_view(saved)
            if not failed:
                if o["status"] == "SUCCESS":
                    pj_done("Order completed successfully",
                            "This order completed without errors, so no AI analysis or further action is needed.")
                else:
                    pj_done(f"Order still in progress ({o['status']})",
                            "The order has not finished yet. The AI analysis becomes available only if the order fails.")
        elif o["status"] == "ERROR":
            pj_ai_assist("order:" + order_id, ai_agent.order_question(o), "order", rca=True)
        else:
            pj_done("No AI analysis needed", "This order has not failed, so the AI is not used for it.")


# ---------------------------------------------------------------- AppDynamics alert
@pop_dialog("AppDynamics alert")
def alert_popup(alert_id):
    s = get_snapshot()
    a = next((x for x in s["alerts"] if x["alert_id"] == alert_id), None)
    if not a:
        st.warning("This alert is no longer in the data.")
        return
    page = pj_nav("alert")
    with st.empty().container(key=f"pj_body_alert_{page}"):   # a new box per page: leaving a page clears it at once
        events = journey.alert_records(alert_id)

        if page == 0:
            pj_head("AppDynamics alert", f"Alert {a['alert_id']}",
                    [(a["state"], STATE_COLORS.get(a["state"], GREY)), (a["severity"], SEV_COLORS.get(a["severity"], GREY))]
                    + ([("NEW", "#15803d")] if is_new(a["last_update"]) else []),
                    [("Application", a["application"]), ("Tier", a["tier"]), ("Node", a["node"]),
                     ("Health rule", a["health_rule"] or a["kind"]), ("First seen (IST)", ist(a["first_seen"])),
                     ("Last update (IST)", ist(a["last_update"])), ("Lifecycle", a["lifecycle"])])
            st.markdown(f"<div class='pj-desc'><b>AppDynamics</b> · {esc(a['summary'])}</div>", unsafe_allow_html=True)
            pj_cards([
                ("Events", PJ_COLORS["AppDynamics"], f"<b>{len(events)}</b> AppDynamics event(s) for this alert"
                 + (f"<br><span class='m'>{esc(a['link'])}</span>" if a.get("link") else "")),
            ])
        elif page == 1:
            items = [{"t": e["t"], "src": "AppDynamics", "title": f"{e['alert_status']} · {e['severity']} · {e['event_type']}",
                      "detail": e["summary"] or ""} for e in events]
            pj_timeline(items)
            st.caption("Times are when it happened in AppDynamics (IST). How each event reached the dashboard "
                       "(producer → Kafka → operational store) is shown on the Analysis page.")
        elif page == 3:
            pj_steps([
                ("Store", "Reads the alert and its events", "operational store · table appdynamics_alerts · filled from "
                 "Kafka topic appdynamics-alerts", f"{len(events)} event(s): {esc(a['lifecycle'])}"),
                ("SOP", "Looks up the runbook for this health rule", "knowledge base (RAG over runbooks and vendor docs)",
                 esc(a["health_rule"] or a["kind"])),
                ("AI", "The AI agent explains the alert and prepares the recommended actions in advance - as soon as "
                 "the alert opens", "AI Diagnosis page",
                 "evidence-based diagnosis from the facts above · numbers and IDs checked by code"),
            ])
            pj_flow([{"t": e["t"], "src": "AppDynamics", "title": f"{e['alert_status']} · {e['severity']}",
                      "flow": ("AppDynamics producer", "appdynamics-alerts", e["received"])} for e in events])
            if a["state"] != "OPEN":
                pj_done("Alert closed - service recovered" if a["state"] == "CLOSED" else "Information event",
                        "AppDynamics closed this alert, the tier is healthy again, so no AI analysis or further action is "
                        "needed." if a["state"] == "CLOSED" else
                        "This is an informational AppDynamics event, not a problem, so no AI analysis is needed.")
        elif a["state"] == "OPEN":                    # an active problem: the AI agent has explained it
            pj_ai_assist(f"alert:{a['alert_id']}", ai_agent.alert_question(a), "alert")
        else:
            pj_done("No AI analysis needed", "This alert is not open, so the AI is not used for it.")


# ---------------------------------------------------------------- ServiceNow incident
@pop_dialog("ServiceNow incident")
def incident_popup(number):
    s = get_snapshot()
    i = next((x for x in s["incidents"] if x["number"] == number), None)
    if not i:
        st.warning("This incident is no longer in the data.")
        return
    page = pj_nav("incident")
    with st.empty().container(key=f"pj_body_incident_{page}"):   # a new box per page: leaving a page clears it at once
        orders = analytics.incidents_orders(i, s["orders"])    # 4-Dec: the failed orders with this incident's error
        o = orders[0] if orders else None
        logs, src = ([], "")
        if o:
            with st.spinner("Searching Splunk for the order's logs ..."):
                logs, src = cached_logs(o["orderId"])
        versions = journey.incident_versions(number)
        linked = (f"{len(orders)} failed IO order(s): " + ", ".join(x["orderId"][:8] for x in orders[:5])
                  + (" …" if len(orders) > 5 else "")) if orders else "no failed IO order found"

        if page == 0:
            pj_head("ServiceNow incident", i["number"],
                    [(i["state"], STATE_COLORS.get(i["state"], GREY)),
                     (i["priority"], PRIORITY_COLORS.get(i["priority"], GREY))]
                    + ([("NEW", "#15803d")] if is_new(i["updated_t"]) else []),
                    [("Assignment group", i.get("assignment_group") or "-"), ("Assigned to", i.get("assigned_to") or
                                                                              "unassigned"),
                     ("Category", i.get("category") or "-"), ("Updated (IST)", ist(i["updated_t"])),
                     ("Failed orders", linked), ("Versions received", len(versions))])
            st.markdown(f"<div class='pj-desc'><b>{esc(i['short_description'])}</b><br>{esc(i.get('description') or '')}"
                        f"</div>", unsafe_allow_html=True)
            if o:
                more = (f"<br><span class='m'>+ {len(orders) - 1} more failed order(s) with the same error: "
                        + esc(", ".join(x["orderId"][:8] for x in orders[1:6])) + "</span>") if len(orders) > 1 else ""
                pj_cards([("Failed IO order with this error", PJ_COLORS["MongoDB"],
                           f"<b>{esc(o['orderId'][:8])}</b> · {esc(o['status'])} · {esc(o['orderType'])}<br>"
                           f"<span class='m'>{esc(o['last_error'][:140])}</span>{more}"),
                          failure_card(logs, src), sop_card(o["last_error"])])
            elif not (i.get("short_description") or "").strip():
                pj_cards([("No failed IO order found", "#B45309",
                           "<span class='m'>This incident has no short description, so the agents cannot tell which "
                           "error it is for. Add the error to its short description.</span>")])
            else:
                pj_cards([("No failed IO order found", "#B45309",
                           "<span class='m'>No failed IO order has this error. The agents investigate failed IO "
                           "orders, so there is nothing to investigate for this incident yet.</span>")])
        elif page == 1:
            items = incident_items(i, "")
            if o:
                for h in o["history"]:
                    items.append({"t": h["created"], "src": "MongoDB",
                                  "title": f"Order {o['orderId'][:8]} {h['status']} (MongoDB)",
                                  "detail": h.get("message") or ""})
                items += splunk_items(logs, src)
            pj_timeline(items)
            st.caption("Times are when it happened in each system (IST). How each record reached the dashboard "
                       "(producer → Kafka → operational store) is shown on the Analysis page.")
        elif page == 3:
            steps = [("Store", "Reads the incident", "operational store · table servicenow_incidents · filled from Kafka "
                      "topic servicenow-incidents", f"{esc(i['priority'])}, {esc(i['state'])}, "
                                                    f"{esc(i.get('assigned_to') or 'unassigned')} · {esc(linked)}")]
            flow = incident_items(i, "")
            if o:
                fp = splunk_client.failure_point(logs)
                sop = sop_knowledge.match(o["last_error"]) if o["last_error"] else None
                steps += [("MongoDB", "Reads the failed order with this error", "operational store · table io_orders "
                           "· the incident's short description has the order's error", f"{esc(o['orderId'][:8])}: "
                                                        f"{esc(' → '.join(h['status'] for h in o['history']))}"),
                          ("Splunk", "Searches Splunk for the order's logs", "Splunk index=main",
                           f"<code>{esc(splunk_client.query_for(o['orderId']))}</code> → {len(logs)} log lines"
                           + (f", failure at <b>{esc(fp.get('service'))} / {esc(fp.get('operation'))}</b>" if fp else "")),
                          ("SOP", "Takes the fix from the approved SOP", "SOP library",
                           f"<b>SOP-{esc(sop['key'])}</b> ({esc(sop['category'])}) matched · used in the AI answer" if sop
                           else f"<b>{esc(agent.NO_SOP_TITLE)}</b> → refer to the support team")]
                by_id = {r["id"]: r for r in journey.order_records(o["orderId"])}
                flow += [{"t": h["created"], "src": "MongoDB", "title": f"Order {h['status']} (record {h['id']})",
                          "flow": ("MongoDB producer", "io-orders", by_id.get(h["id"], {}).get("received"))}
                         for h in o["history"]]
            if o and o["status"] == "ERROR":
                steps.append(("AI", "The AI agent prepares the troubleshooting and resolution steps of the failed "
                              "order, with the RCA document, in advance", "AI Diagnosis page",
                              "evidence-based diagnosis from the facts above · numbers and IDs checked by code"))
            pj_steps(steps)
            pj_flow(flow, splunk=f"searched live in Splunk index=main for the order (not sent through Kafka) · "
                                 f"{len(logs)} log lines" if o else None)
            if not i["open"]:
                pj_done(f"Incident {i['state'].lower()}", "This incident is already "
                        f"{i['state'].lower()}, so no AI analysis or further action is needed.")
        elif not i["open"]:
            pj_done("No AI analysis needed", "This incident is closed, so the AI is not used for it.")
        elif o and o["status"] == "ERROR":           # the incident of a failed order: the agent's diagnosis of it
            pj_ai_assist("order:" + o["orderId"], ai_agent.order_question(o), "order", rca=True,
                         note=f"Incident {esc(i['number'])} is open for the error of IO order "
                              f"<b>{esc(o['orderId'][:8])}</b>"
                              + (f" (and {len(orders) - 1} more order(s) with the same error)" if len(orders) > 1
                                 else "") + ". The AI agent's diagnosis and RCA of that order:")
        elif o:
            pj_done("No AI analysis needed", f"IO order {o['orderId'][:8]} is now {o['status']}, not failed, "
                                             f"so there is nothing for the AI to diagnose.")
        else:
            pj_done("No AI analysis", "No failed IO order has this incident's error, so the agents have nothing to "
                                      "investigate for it yet. The AI agent prepares diagnoses for failed IO orders "
                                      "and open AppDynamics alerts.")


# ---------------------------------------------------------------- AI Agent page (sidebar 'AI Agent')
def _ms(name, color="", size=22):
    return f"<span class='af-ms' style='font-size:{size}px;{'color:' + color if color else ''}'>{name}</span>"


def _af_time(text, fmt="%H:%M:%S"):
    t = analytics.parse_utc(text) if isinstance(text, str) else text
    return ist(t, fmt) if t else "-"


def _af_dur(a, b):
    ta, tb = analytics.parse_utc(a), analytics.parse_utc(b) if b else analytics.now_utc()
    if not ta or not tb:
        return "-"
    sec = max(0.0, (tb - ta).total_seconds())
    if sec < 1:
        return "under 1 s"
    return f"{sec:.1f} s" if sec < 60 else f"{int(sec // 60)} min {int(sec % 60)} s"


def _error_type(meta):
    sig = (meta or {}).get("signature") or ""
    part = sig.split("|")[1] if "|" in sig else ""
    return part if part.startswith("SOP-") else "Not in SOP" if part == "NOSOP" else part or "-"


AG_KIND = {"detect": ("error", "#DC2626"), "trigger": ("person", "#2563EB"), "start": ("smart_toy", "#7C3AED"),
           "decision": ("psychology", "#7C3AED"), "finish": ("psychology", "#7C3AED"),
           "rca_ai": ("psychology", "#7C3AED"), "reuse": ("history", "#7C3AED"), "tool": ("database", "#0284C7"),
           "compare": ("compare_arrows", "#0F9D8A"), "check": ("verified", "#0F9D8A"), "sla": ("schedule", "#667085"),
           "output": ("description", "#0F9D8A"), "llm": ("memory", "#667085"), "refused": ("block", "#D97706"),
           "retry": ("replay", "#D97706"), "budget": ("timer", "#D97706"), "partial": ("warning", "#D97706"),
           "waiting": ("hourglass_top", "#D97706"), "refresh": ("sync", "#0F9D8A"),
           "nosop": ("rule", "#D97706"), "history": ("inventory_2", "#0F9D8A"),
           # multi-agent workflow
           "agent_start": ("play_circle", "#2563EB"), "agent_done": ("task_alt", "#0F9D8A"),
           "agent_skip": ("skip_next", "#667085"), "llm_call": ("psychology", "#7C3AED"),
           "route": ("alt_route", "#0F9D8A"), "action": ("build", "#2563EB"),
           # the 6 parent agents (27-Nov)
           "parent_start": ("account_tree", "#1E3A8A"), "parent_done": ("account_tree", "#0F9D8A")}
SHOW_AGENT_CARD = False          # the 10-agent card on the AI Agent page; False = the timeline only (24-Nov)
WF_STATUS = {"Pending": "#98A2B3", "Running": "#2563EB", "Completed": "#0F9D8A", "Skipped": "#667085",
             "Failed": "#DC2626", "Partial": "#D97706"}
WF_AGENT_COLOR = {"ticket_executor": "#2563EB", "ticket_receiver": "#0284C7", "ticket_classifier": "#0284C7", "coordinator": "#7C3AED",
                  "splunk_detective": "#0F9D8A", "code_investigator": "#0F9D8A", "sop_agent": "#0F9D8A",
                  "historical_agent": "#0F9D8A", "rca_analyst": "#7C3AED", "rca_validator": "#0F9D8A",
                  "ticket_updater": "#2563EB",
                  "intake_agent": "#1E3A8A", "decision_agent": "#1E3A8A", "investigation_agent": "#1E3A8A",
                  "remediation_agent": "#1E3A8A", "rca_agent": "#1E3A8A", "servicenow_agent": "#1E3A8A"}


def agent_workflow_card(flow, running, head=""):
    """The multi-agent workflow of one investigation: every agent with its responsibility, status, output and time,
    in workflow order (the four investigation agents grouped as 'in parallel'). Read only, from the saved flow."""
    rows, par_open = [], False
    for n, a in enumerate(flow.get("agents") or [], 1):
        aid = a.get("id")
        status = a.get("status") or "Pending"
        colour = WF_STATUS.get(status, GREY)
        par = wf_registry.STAGE.get(aid) == 4
        if par and not par_open:
            rows.append("<div class='wf-par-h'>In parallel (routed by the Coordinator)</div><div class='wf-par'>")
            par_open = True
        elif not par and par_open:
            rows.append("</div>")
            par_open = False
        secs = a.get("seconds")
        out = a.get("output") or ("working on it …" if status == "Running" else "")
        rows.append(f"<div class='wf-row'><div class='wf-n' style='--c:{colour}'>"
                    f"{_ms(wf_registry.ICON.get(aid, 'smart_toy'), colour, 18)}</div>"
                    f"<div class='wf-name'><b>{n}. {esc(a.get('name') or aid)}</b><div>{esc(a.get('role') or '')}</div>"
                    f"</div><div><span class='ag-badge' style='--c:{colour}'>{esc(status)}</span></div>"
                    f"<div class='wf-out'>{esc(out)}<div class='u'>{esc(a.get('uses') or '')}</div></div>"
                    f"<div class='wf-sec'>{f'{secs:.1f} s' if isinstance(secs, (int, float)) and secs else ''}</div>"
                    f"</div>")
    if par_open:
        rows.append("</div>")
    note = "Multi-agent workflow (LangGraph)" + (" · statuses update live" if running else "")
    st.markdown(f"<div class='ag-card'><h4>AI Agents — Investigation Workflow</h4><div class='ag-note' "
                f"style='margin:-6px 0 4px'>{head}</div><div class='ag-note' style='margin:0 0 8px'>{note}</div>"
                f"{''.join(rows)}</div>", unsafe_allow_html=True)
    with st.expander("Agent details – what each agent found"):
        for a in flow.get("agents") or []:
            if a.get("detail"):
                st.markdown(f"**{a.get('name')}** – {a.get('status')}  \n" + "\n".join(
                    f"- {d}" for d in a["detail"]))


def ai_agent_page():
    """AI Agent - Investigation Activity: what the AI agent is doing now (or did last), one line per REAL step,
    exactly as ai_agent.py recorded it. Read only: this page never starts the AI."""
    rows, waiting = [], 0
    for x in event_store.ai_overview():
        if x["kind"] == "order" and x["status"] == "queued":
            waiting += 1
        if x["kind"] != "order" or x["status"] not in ("running", "done", "error"):
            continue
        r = event_store.ai_get(x["key"])
        flow = (r.get("meta") or {}).get("flow") or {}
        if flow.get("v") == 5 and flow.get("events"):
            rows.append((r, flow))
    if not rows:
        st.markdown("<div class='ag-card'><h4>AI Agent — Investigation Activity</h4><div class='ag-note'>No "
                    "investigation yet - the AI agent starts as soon as an IO order fails.</div></div>",
                    unsafe_allow_html=True)
        return
    running = [rf for rf in rows if rf[0]["status"] == "running"]
    r, flow = running[0] if running else max(rows, key=lambda rf: rf[0].get("finished_at") or "")
    meta = r.get("meta") or {}
    if r["status"] == "running":
        badge = ("In progress", "#2563EB")
    elif r["status"] == "error":
        badge = ("Failed", "#DC2626")
    else:
        first = next((e["t"] for e in flow["events"] if e.get("kind") not in ("detect", "trigger", "waiting")),
                     flow.get("detected"))                 # the agent's first real step (not the time spent waiting)
        badge = (f"Completed in {_af_dur(first, flow.get('finished'))}"
                 + (" · partial" if meta.get("partial") else ""), "#D97706" if meta.get("partial") else "#0F9D8A")
    lines = []
    for e in flow["events"]:
        icon, colour = AG_KIND.get(e.get("kind"), ("check_circle", "#0F9D8A"))
        if e.get("kind") == "compare" and "✗" in e.get("short", ""):
            colour = "#D97706"
        if e.get("kind") == "agent_done" and (e.get("short") or "").startswith(("failed", "partial")):
            icon, colour = "warning", "#DC2626" if e["short"].startswith("failed") else "#D97706"
        t = analytics.parse_utc(e.get("t")) if e.get("t") else None
        day = t and ist(t, "%d-%b") != ist(analytics.now_utc(), "%d-%b")
        who = e.get("agent")
        chip = (f"<span class='ag-who' style='--c:{WF_AGENT_COLOR.get(who, BLUE)}'>{esc(wf_registry.short(who))}</span>"
                if who in wf_registry.NAME else "")
        lines.append(f"<div class='ag-line'><span class='t'>{_af_time(e.get('t'), '%d-%b %H:%M' if day else '%H:%M:%S')}"
                     f"</span>{_ms(icon, colour, 20)}"
                     f"<span>{chip}{esc(e.get('short') or e.get('text') or '')}</span></div>")
    now = meta.get("now") or {}
    if r["status"] == "running" and now.get("text"):
        lines.append(f"<div class='ag-line'><span class='t'>{_af_time(now.get('t'))}</span>"
                     f"{_ms('hourglass_top', '#2563EB', 20)}<span style='color:#2563EB'>{esc(now['text'])} "
                     f"({_af_dur(now.get('t'), None)} so far)</span></div>")
    err = (f"<div class='ag-note' style='color:#DC2626'>{esc(r.get('error') or '')}</div>"
           if r["status"] == "error" else "")
    when = "Investigating now" if r["status"] == "running" else "Last investigation"
    head = (f"{when} · order <b style='color:#2563EB'>{esc(r['key'][6:14])}</b> · {esc(_error_type(meta))} &nbsp;"
            f"<span class='ag-badge' style='--c:{badge[1]}'>{esc(badge[0])}</span>"
            + (f" &nbsp;· next: {waiting} order{'s' if waiting != 1 else ''} waiting in the queue" if waiting else ""))
    if flow.get("agents") and SHOW_AGENT_CARD:  # the agent card (off for the demo, 24-Nov): timeline only
        agent_workflow_card(flow, r["status"] == "running", head)
        title, head = "Workflow timeline", "Every step in time order, tagged with the agent that did it"
    else:
        title = "AI Agent — Investigation Activity"
    st.markdown(f"<div class='ag-card'><h4>{title}</h4><div class='ag-note' style='margin:-6px 0 12px'>{head}</div>"
                f"{''.join(lines)}{err}</div>", unsafe_allow_html=True)
    agent_history([rf for rf in rows if rf[0]["key"] != r["key"]])


def agent_history(rows):
    """Earlier investigations, each in 3 lines: completed, the tools the AI picked, the RCA. Read only."""
    st.markdown("<div class='sec-h'>Investigation history<span>Earlier investigations of failed IO orders, in short"
                "</span></div>", unsafe_allow_html=True)
    if not rows:
        st.markdown("<div class='muted'>No earlier investigation yet.</div>", unsafe_allow_html=True)
        return
    f1, f2, f3 = st.columns([2, 2, 1.4])
    q = f1.text_input(":material/search: Order ID", key="agh_q", placeholder="First characters of the order ID")
    types = sorted({_error_type(rf[0].get("meta")) for rf in rows})
    typ = f2.selectbox(":material/category: Error type", ["All error types"] + types, key="agh_type")
    periods = ["Select a period", "Last 24 hours", "Last 7 days", "All history"]
    if st.session_state.get("agh_period") not in periods:
        st.session_state["agh_period"] = periods[0]
    per = f3.selectbox(":material/calendar_month: Period", periods, key="agh_period")
    # the list is shown only after a period is chosen, or for an order ID typed in the search
    if per == "Select a period" and not q.strip():
        st.markdown("<div class='agh-hint'>Choose a period to see earlier investigations (or type an order ID)."
                    "</div>", unsafe_allow_html=True)
        return
    now, keep = analytics.now_utc(), []
    for r, flow in sorted(rows, key=lambda rf: rf[0].get("finished_at") or "", reverse=True):
        fin = analytics.parse_utc(r.get("finished_at")) if r.get("finished_at") else None
        if q.strip() and not r["key"][6:].lower().startswith(q.strip().lower()):
            continue
        if typ != "All error types" and _error_type(r.get("meta")) != typ:
            continue
        if per in ("Last 24 hours", "Last 7 days") and (not fin or (now - fin).total_seconds() >
                                                        (86400 if per == "Last 24 hours" else 7 * 86400)):
            continue
        keep.append((r, flow, fin))
    if not keep:
        st.markdown("<div class='muted'>No investigation matches these filters.</div>", unsafe_allow_html=True)
        return
    per_page = 10
    pages = max(1, -(-len(keep) // per_page))
    sig = (q.strip().lower(), typ, per)
    if st.session_state.get("agh_sig") != sig:          # new filters: back to the first page
        st.session_state["agh_sig"], st.session_state["agh_page"] = sig, 1
    page = min(max(1, st.session_state.get("agh_page", 1)), pages)
    cards = []
    for r, flow, fin in keep[(page - 1) * per_page: page * per_page]:
        meta = r.get("meta") or {}
        tools = [re.match(r"AI chose (.+?) – ", e.get("short") or "").group(1) for e in flow["events"]
                 if e.get("kind") == "decision" and re.match(r"AI chose (.+?) – ", e.get("short") or "")]
        first = next((e["t"] for e in flow["events"] if e.get("kind") not in ("detect", "trigger", "waiting")),
                     flow.get("detected"))
        if r["status"] == "error":
            done, c1, badge = f"Investigation failed – {r.get('error') or 'see the log'}", RED, ("Failed", RED)
        elif meta.get("partial"):
            done, c1, badge = (f"Investigation completed with a partial result – {meta['partial']}", AMBER,
                               ("Partial", AMBER))
        else:
            done, c1, badge = (f"Investigation completed in {_af_dur(first, flow.get('finished'))}", GREEN,
                               ("Completed", GREEN))
        if flow.get("agents"):
            cnt = Counter(a.get("status") for a in flow["agents"])
            verdict = ((meta.get("workflow") or {}).get("verdict") or "")
            used = ("Agents: " + ", ".join(f"{v} {k.lower()}" for k, v in cnt.items())
                    + (f" · RCA validation {verdict}" if verdict else ""))
        elif tools:
            used = "Tools the AI picked: " + " → ".join(tools)
        elif meta.get("mode") == "reused":
            used = "No new tools – the saved AI analysis was reused after Python re-checked the evidence"
        else:
            used = "No tools picked"
        rca_line = (f"RCA generated – {r['rca_id']}" if r.get("rca_id") else "No RCA document")
        cards.append(
            f"<div class='agh'><div class='agh-top'><b>{esc(r['key'][6:14])}</b><span>{esc(_error_type(meta))}</span>"
            f"<span>{esc(ist(fin, '%d-%b %H:%M') if fin else '-')} IST</span>"
            f"<em class='ag-badge' style='--c:{badge[1]}'>{badge[0]}</em></div>"
            f"<div class='agh-l'>{_ms('task_alt', c1, 18)}<span>{esc(done)}</span></div>"
            f"<div class='agh-l'>{_ms('construction', BLUE, 18)}<span>{esc(used)}</span></div>"
            f"<div class='agh-l'>{_ms('description', GREEN if r.get('rca_id') else GREY, 18)}<span>{esc(rca_line)}"
            f"</span></div></div>")
    st.markdown("".join(cards), unsafe_allow_html=True)
    with st.container(key="aghpg"):
        a = (page - 1) * per_page + 1
        st.markdown(f"<div class='pt-count'>Showing <b>{a}–{min(page * per_page, len(keep))}</b> of "
                    f"<b>{len(keep)}</b> investigation(s), newest first</div>", unsafe_allow_html=True)
        if pages > 1:
            lo = max(1, min(page - 2, pages - 4))
            st.button("‹", key="aghpg_prev", disabled=page <= 1,
                      on_click=lambda: st.session_state.update({"agh_page": page - 1}))
            for n in range(lo, min(pages, lo + 4) + 1):
                st.button(str(n), key=f"aghpg_{n}", type="primary" if n == page else "secondary",
                          on_click=lambda n=n: st.session_state.update({"agh_page": n}))
            st.button("›", key="aghpg_next", disabled=page >= pages,
                      on_click=lambda: st.session_state.update({"agh_page": page + 1}))


def open_popup(kind, key, page=0):
    """Open a pop-up on its first page (or on the page asked for, e.g. AI Diagnosis from the AI Agent Flow)."""
    st.session_state["pj_page"] = page
    {"order": order_popup, "alert": alert_popup, "incident": incident_popup}[kind](key)


# Pages: the left sidebar is the only navigation (no tab strip). Every page has its own box; only the page picked in
# the sidebar is shown, the others are hidden - each page's code and functions are exactly as before.
PAGE = st.session_state.get("main_tab") if st.session_state.get("main_tab") in TAB_NAMES else "Overview"
PAGE_TITLES = {"Overview": ("Overview", "Live health of services, IO orders and incidents"),
               "IO Orders": ("IO Orders", "Order status from MongoDB via Kafka, with the AI diagnosis of every failed order"),
               "AppDynamics Alerts": ("AppDynamics", "Service health by tier and health-rule alerts"),
               "ServiceNow Incidents": ("ServiceNow Incidents", "Incident lifecycle, priority and SLA"),
               "AI Assistant": ("", ""),
               "AI Agent": ("AI Agent", "Background investigations of failed IO orders")}
st.session_state["main_tab"] = PAGE
_SLUG = {name: re.sub(r"[^a-z0-9]", "", name.lower()) for name in TAB_NAMES}
st.markdown("<style>" + "".join(f".st-key-page_{_SLUG[n]}, [data-testid='stLayoutWrapper']:has(> .st-key-page_{_SLUG[n]}) "
                                f"{{display:none !important;}}" for n in TAB_NAMES if n != PAGE) + "</style>"
            + (f"<div class='page-title'>{esc(PAGE_TITLES[PAGE][0])}<span>{esc(PAGE_TITLES[PAGE][1])}</span></div>"
               if PAGE_TITLES[PAGE][0] else ""), unsafe_allow_html=True)
tab_over, tab_orders, tab_appd, tab_snow, tab_ai, tab_agent = (st.container(key=f"page_{_SLUG[n]}") for n in TAB_NAMES)
# Only the page on screen is built. Streamlit forgets the value of a filter it did not draw, so the filters of the
# other pages are kept here: search, status, dates, rows per page ... are as you left them when you come back.
PAGE_FILTERS = {
    "IO Orders": ["f_search", "f_status", "f_cat", "f_sla", "o_period", "o_period_dates", "o_export", "order_pick",
                  "orders_per"],
    "AppDynamics Alerts": ["a_search", "a_sev", "a_state", "a_period", "a_period_dates", "a_export", "alert_pick",
                           "alerts_per"],
    "ServiceNow Incidents": ["i_search", "i_view", "i_prio", "i_period", "i_period_dates", "incidents_per"],
    "AI Agent": ["agh_q", "agh_type", "agh_period"],
}
for _page, _keys in PAGE_FILTERS.items():
    if _page != PAGE:
        for _k in _keys:
            if _k in st.session_state:
                st.session_state[_k] = st.session_state[_k]
TAB_SWITCH = True


# ================================================================ OVERVIEW
def render_ai_health():
    """True telemetry of the AI we use: model, server, memory, knowledge base, usage and guardrails."""
    ai = source_status()["AI"]
    rs = rag.status()
    s = agent.STATS
    answered = s["questions"] - s["instant"] - s["failures"]
    avg = f"{s['seconds_total'] / answered:.0f} s" if answered else "-"
    kinds = rs["by_kind"]
    exp = analytics.parse_utc(ai["expires"]) if ai.get("expires") else None
    rows = [
        ("Model", f"{ai['model']} on Ollama {ai['version']}"),
        ("Status", f"<span class='hd' style='background:{GREEN if ai['online'] else RED}'></span>"
                   + ("Online" if ai["online"] else "Offline")),
        ("Runs on", f"{ai['processor']}" + (f" - loaded in memory until {ist(exp, '%H:%M IST')}" if exp else
                                             " - loaded in memory" if ai["loaded"] else " - not loaded yet")),
        ("Knowledge base (RAG)", f"{kinds.get('sop', 0)} SOP, {kinds.get('internal', 0)} runbook, "
                                 f"{kinds.get('external', 0)} vendor-doc chunks"),
        ("Search", rag.method_text()),
        ("Agent", f"{len(agent.TOOLS)} tools - adaptive depth - answers never cut"),
        ("Usage since start", f"{s['questions']} answers ({s['instant']} instant), avg {avg}"
                              + (f", last {s['last_seconds']} s" if s["last_seconds"] else "")),
        ("Guardrails", f"numbers from code, exact SOP steps, number check ({s['corrections']} corrections), "
                       f"{s['failures']} failures"),
    ]
    st.markdown("".join(f"<div class='hr'><span class='k'>{k}</span><span class='v'>{v}</span></div>"
                        for k, v in rows), unsafe_allow_html=True)


if PAGE == "Overview":                 # only the page on screen is built (speed)
    with tab_over:
        @st.fragment(run_every=REFRESH)
        def overview():
            s = get_snapshot()
            ok, ak, ik = s["order_kpis"], s["alert_kpis"], s["incident_kpis"]
            sla_total = ok["sla_at_risk"] + ik["sla_at_risk"]
            hp = ak["service_health_pct"]
            trend = health_trend(s["alerts"], s["tiers"])
            now = analytics.now_utc()

            new_fail = sum(1 for o in s["orders"] if o["status"] == "ERROR" and o["last_update"]
                           and (now - o["last_update"]).total_seconds() <= 3600)
            new_crit = sum(1 for a in s["alerts"] if a["state"] == "OPEN" and a["severity"] == "Critical"
                           and a["first_seen"] and (now - a["first_seen"]).total_seconds() <= 3600)

            # order: failed orders, open incidents, SLA risks, critical alerts, AppDynamics service health
            c = st.columns(5)
            kpi_card(c[0], "cart", "Failed Orders", ok["failed"], RED,
                     f"of {ok['total']} orders · {ok['recovered']} recovered · {new_fail} in last hour")
            kpi_card(c[1], "incident", "Open Incidents", ik["open"], ORANGE,
                     f"P1 {ik['critical_open']} · P2 {ik['high_open']} · {ik['unassigned_open']} unassigned")
            kpi_card(c[2], "clock", "SLA Risks", sla_total, AMBER,
                     f"{ok['sla_at_risk']} orders · {ik['sla_at_risk']} P1 incidents")
            kpi_card(c[3], "alert", "Critical Alerts", ak["critical_open"], RED,
                     f"{ak['open']} open AppD alerts · {new_crit} new in last hour")
            kpi_card(c[4], "pulse", "AppDynamics Service Health", f"{hp:.1f}%" if hp is not None else "-",
                     health_color(hp), f"{ak['tiers_unhealthy']} of {ak['tiers_monitored']} services with active alerts"
                     if ak["tiers_monitored"] else "")
            card_link(c[0], "kpi_failed", "View failed orders  ›", "IO Orders",
                      {"f_status": ["ERROR"] if "ERROR" in ok["by_status"] else [], "f_cat": [], "f_search": "",
                       "f_sla": False})
            card_link(c[1], "kpi_incidents", "View open incidents  ›", "ServiceNow Incidents", {"i_view": "Open"})
            if ik["sla_at_risk"] or not ok["sla_at_risk"]:
                card_link(c[2], "kpi_sla", "View SLA risks  ›", "ServiceNow Incidents", {"i_view": "SLA at risk"})
            else:
                card_link(c[2], "kpi_sla", "View SLA risks  ›", "IO Orders",
                          {"f_status": [], "f_cat": [], "f_search": "", "f_sla": True})
            card_link(c[3], "kpi_critical", "View critical alerts  ›", "AppDynamics Alerts",
                      {"a_state": ["OPEN"], "a_sev": ["Critical"], "a_tiers": False})
            card_link(c[4], "kpi_health", "View service health  ›", "AppDynamics Alerts",
                      {"a_state": ["OPEN"], "a_sev": [], "a_tiers": True})

            render_live_events()

            with st.expander("How these numbers are calculated"):
                st.markdown(
                    f"- **AppDynamics service health {hp if hp is not None else '-'}%** = AppDynamics tiers *without* an open "
                    f"health-rule violation / all tiers seen in AppDynamics ({ak['tiers_monitored'] - ak['tiers_unhealthy']}"
                    f" of {ak['tiers_monitored']}). A tier is unhealthy while it has at least one OPEN violation "
                    f"(warning or critical); it is healthy again when the violation is CLOSED.\n"
                    f"- **Open incidents {ik['open']}** = ServiceNow incidents whose state is not Resolved / Closed / "
                    f"Canceled (P1 = priority 1 - Critical, P2 = 2 - High).\n"
                    f"- **Critical alerts {ak['critical_open']}** = OPEN AppDynamics health-rule violations with severity "
                    f"Critical ({ak['open']} open violations of any severity; 'new in last hour' = opened in the last 60 min).\n"
                    f"- **Failed orders {ok['failed']}** = IO orders whose *latest* status in MongoDB is ERROR, out of "
                    f"{ok['total']} distinct order IDs. *Recovered* = failed earlier, latest status SUCCESS. "
                    f"'In last hour' = failed orders whose last status update was in the last 60 min.\n"
                    f"- **SLA risks {sla_total}** = orders still PLANNED/PENDING with no status update for more than "
                    f"{analytics.SLA_ORDER_MINUTES} min ({ok['sla_at_risk']}) + P1 incidents still New or unassigned "
                    f"for more than {analytics.SLA_P1_MINUTES} min ({ik['sla_at_risk']}). The thresholds are POC values "
                    f"- set them to the client's real SLA in analytics.py.\n"
                    f"- All numbers are computed by code from the data received via Kafka on every refresh; the AI "
                    f"never calculates them.")

            # row 1: IO orders - latest status + why they fail
            c1, c2 = st.columns([1, 1.35])
            with c1:
                with st.container(border=True):
                    st.markdown("<div class='sec'>IO orders by latest status</div>", unsafe_allow_html=True)
                    if ok["by_status"]:
                        items = list(ok["by_status"].items())
                        donut([k for k, _ in items], [v for _, v in items], [STATUS_COLORS.get(k, GREY) for k, _ in items],
                              f"<b>{ok['total']}</b><br>orders", 250)
                    else:
                        empty("Waiting for IO orders from Kafka...", 250)

            with c2:
                with st.container(border=True):
                    st.markdown("<div class='sec'>Top order failure categories</div>", unsafe_allow_html=True)
                    cats = ok["by_error_category"]
                    if cats:
                        d = pd.DataFrame(sorted(cats.items(), key=lambda x: x[1]), columns=["category", "orders"])
                        fig = go.Figure(go.Bar(x=d["orders"], y=d["category"], orientation="h", text=d["orders"],
                                               marker_color=[ORANGE if c_ == "Not in SOP" else RED for c_ in d["category"]],
                                               textposition="outside", cliponaxis=False,
                                               hovertemplate="%{y}: %{x}<extra></extra>"))
                        fig.update_xaxes(showticklabels=False, showgrid=False)
                        show(style(fig, 260))
                    else:
                        empty("No failed orders", 260)
            # row 2: ServiceNow - open incidents by priority + the open incidents behind it
            c1, c2 = st.columns([1, 1.6])
            with c1:
                with st.container(border=True):
                    st.markdown("<div class='sec'>Open incidents by priority</div>", unsafe_allow_html=True)
                    pr = ik["by_priority_open"]
                    if pr:
                        items = sorted(pr.items())
                        donut([k for k, _ in items], [v for _, v in items],
                              [PRIORITY_COLORS.get(k, GREY) for k, _ in items], f"<b>{ik['open']}</b><br>open", 250)
                    else:
                        empty("No open incidents", 250)

            with c2:
                with st.container(border=True):
                    top_inc = sorted([i for i in s["incidents"] if i["open"]],
                                     key=lambda i: (i.get("p") or "9", -(i["updated_t"].timestamp() if i["updated_t"] else 0)))
                    st.markdown("<div class='sec'>Open incidents</div>", unsafe_allow_html=True)
                    state_c = {"New": PURPLE, "In Progress": AMBER, "On Hold": GREY, "Resolved": GREEN, "Closed": GREEN}
                    if top_inc:                      # display only - the pop-ups are on the Incidents page
                        st.markdown("<div class='ovt-wrap'><table class='ovt'><tr><th>Number</th><th>Priority</th><th>State</th>"
                                    "<th>Assigned to</th><th>Short description</th></tr>" + "".join(
                                        f"<tr><td class='nw'><b class='inc'>{esc(i['number'])}</b><span class='sub'>"
                                        f"{ist(i['updated_t'], '%d-%b %H:%M')}</span></td>"
                                        f"<td>{pill(i.get('priority'), PRIORITY_COLORS.get(i.get('priority'), GREY), solid=str(i.get('priority', '')).startswith('1'))}</td>"
                                        f"<td>{pill(i.get('state'), state_c.get(i.get('state'), BLUE))}</td>"
                                        f"<td>{esc(i['assigned_to']) if i.get('assigned_to') else '<span class=pt-mute>Unassigned</span>'}</td>"
                                        f"<td class='el'>{esc(i.get('short_description') or '–')}</td></tr>"
                                        for i in top_inc[:5]) + "</table></div>", unsafe_allow_html=True)
                    else:
                        empty("No open incidents", 200)
                    if len(top_inc) > 5 and st.button(f"View all {len(top_inc)} open incidents on the Incidents page  ›",
                                                      key="ov_inc_all"):
                        go_to("ServiceNow Incidents", {"o_period": "All data", "a_period": "All data", "i_period": "All data",
                                                       "a_search": "", "i_search": "", "i_prio": [], "i_view": "Open"})

            # row 3: AppDynamics - health trend + the services behind it
            c1, c2 = st.columns([1.3, 1])
            with c1:
                with st.container(border=True):
                    st.markdown("<div class='sec'>Service health trend (live, last 60 min)</div>", unsafe_allow_html=True)
                    if trend.empty:
                        empty("Waiting for AppDynamics alerts from Kafka...", 250)
                    else:
                        fig = go.Figure(go.Scatter(x=trend["time"], y=trend["health"], mode="lines",
                                                   line=dict(color=GREEN, width=3, shape="hv"), fill="tozeroy",
                                                   fillcolor="rgba(34,197,94,0.12)",
                                                   hovertemplate="%{x|%H:%M}  %{y}%<extra></extra>"))
                        for t, h, label in trend_drops(trend, s["alerts"]):
                            fig.add_trace(go.Scatter(x=[t], y=[h], mode="markers", marker=dict(color=RED, size=10),
                                                     hovertemplate=f"{esc(label)}<extra></extra>"))
                            fig.add_annotation(x=t, y=h, text=f"Health dropped to {h:.0f}%<br>{esc(label)}",
                                               showarrow=True, arrowcolor="#667085", ax=0, ay=-48, align="left",
                                               bgcolor="#FFFFFF", bordercolor="#E4E7EC", font=dict(size=11, color="#344054"))
                        fig.update_yaxes(range=[0, 115], ticksuffix="%")
                        show(style(fig, 250))
            with c2:
                with st.container(border=True):
                    rows = service_rows(s)
                    st.markdown(f"<div class='sec'>Service status ({len(rows)} services in AppDynamics)</div>",
                                unsafe_allow_html=True)
                    hc = {"Critical": RED, "Warning": AMBER, "Healthy": GREEN}
                    st.markdown("<div class='ovt-wrap'><table class='ovt'><tr><th>Service (tier)</th><th>Health</th><th class='n'>Alerts</th>"
                                "<th class='n'>Critical</th><th class='n'>Warning</th></tr>" + "".join(
                                    f"<tr><td>{esc(r['service'])}<span class='sub'>{esc(r['app']).replace('_', '_<wbr>')}</span></td>"
                                    f"<td class='nw'><span class='dot' style='background:{hc[r['status']]}'></span>"
                                    f"{r['status']}</td><td class='n'>{r['alerts']}</td><td class='n'>{r['critical']}</td>"
                                    f"<td class='n'>{r['warning']}</td></tr>" for r in rows) + "</table></div>",
                                unsafe_allow_html=True)
            # row 4: AI health report + recent alerts
            c1, c2 = st.columns(2)
            with c1:
                with st.container(border=True):
                    st.markdown("<div class='sec'>AI health report</div>", unsafe_allow_html=True)
                    render_ai_health()
            with c2:
                with st.container(border=True):
                    st.markdown("<div class='sec'>Recent alerts</div>", unsafe_allow_html=True)
                    rows = []
                    for a in s["alerts"][:6]:
                        what = a["health_rule"] or a["kind"].replace("_", " ").title()
                        state = "" if a["state"] == "EVENT" else f" · {a['state']}"
                        rows.append(f"<div class='alert-row'><div class='sev' style='background:{SEV_COLORS[a['severity']]}'>"
                                    f"</div><div><div class='alert-t'>{esc(what if len(what) <= 42 else what[:40] + '...')}</div>"
                                    f"<div class='alert-s'>"
                                    f"{esc(a['tier'])} · {ist(a['last_update'], '%H:%M')}{state}</div></div></div>")
                    st.markdown("".join(rows) or "<div class='alert-s'>No alerts yet</div>", unsafe_allow_html=True)

            st.caption(f"Last refresh {ist(s['generated_at'], '%H:%M:%S IST')}")

        overview()

        with st.expander("Failed orders, their incidents and anomaly details"):
            s = get_snapshot()
            st.markdown("**Failed IO orders and the open incident for their error** (the error in the incident's "
                        "short description)")
            if s["links"]:
                st.dataframe(pd.DataFrame(s["links"]), hide_index=True, use_container_width=True)
            else:
                st.caption("No failed order has an open incident for its error.")
            st.markdown("**Statistical anomaly detection** (alert rate vs each tier's own baseline)")
            if s["anomalies"]:
                st.dataframe(pd.DataFrame(s["anomalies"]), hide_index=True, use_container_width=True)
            else:
                st.caption("No anomaly: every tier's alert rate in the last 15 min is within its baseline "
                           "(needs about 1 hour of alert history to learn a baseline).")


# ================================================================ IO ORDERS
if PAGE == "IO Orders":                 # only the page on screen is built (speed)
    with tab_orders:
        @st.fragment(run_every=REFRESH)
        def orders_table():
            s = get_snapshot()
            kpi_box = st.container()                       # the cards are drawn above the filters, filled below
            all_kpis = s["order_kpis"]
            custom = st.session_state.get("o_period") == "Custom dates"
            tc = st.columns([2.6, 1.9, 1.9, 1.6] + ([1.9] if custom else []) + [1.2], vertical_alignment="bottom")
            search = tc[0].text_input(":material/search: Search", key="f_search", placeholder="Order ID or stack")
            status_f = tc[1].multiselect(":material/filter_list: Status", sorted(all_kpis["by_status"]), key="f_status")
            cat_f = tc[2].multiselect(":material/category: Failure category", sorted(all_kpis["by_error_category"]),
                                      key="f_cat")
            start, end, plabel = period_filter([tc[3], tc[4] if custom else tc[3]], "o_period")
            sla_only = tc[-1].checkbox("SLA at risk only", key="f_sla")
            period_orders = [o for o in s["orders"] if in_period([h["created"] for h in o["history"]], start, end)]
            ok = analytics.order_kpis(period_orders)      # the cards follow the selected date range
            kpi_row(kpi_box, [("Orders", ok["total"], BLUE), ("Failed", ok["failed"], RED),
                              ("Successful", ok["success"], GREEN), ("Open", ok["open"], PURPLE),
                              ("SLA at risk", ok["sla_at_risk"], AMBER),
                              ("Success rate", f"{ok['success_pct']}%" if ok["success_pct"] is not None else None, NAVY)])
            rows = [o for o in period_orders
                    if (not status_f or o["status"] in status_f)
                    and (not cat_f or o["error_category"] in cat_f)
                    and (not search or search.lower() in (o["orderId"] + o["stack"]).lower())
                    and (not sla_only or o["orderId"] in ok["sla_orders"])]
            # errors that are NOT in the SOP always come first (failed ones on top), then newest first
            rows.sort(key=lambda o: 0 if o["error_category"] == "Not in SOP" and o["status"] == "ERROR"
                      else 1 if o["error_category"] == "Not in SOP" else 2)
            if sla_only and not rows:
                st.success(f"No order is at SLA risk (PLANNED/PENDING without update for more than "
                           f"{analytics.SLA_ORDER_MINUTES} min).")
            df = pd.DataFrame([{"orderId": o["orderId"], "status": o["status"], "orderType": o["orderType"],
                                "stack": o["stack"], "csiAppId": o["csiAppId"], "error category": o["error_category"],
                                "message": o["last_error"] if o["status"] == "ERROR" else o["message"],
                                "attempts": o["attempts"], "created (IST)": ist(o["first_seen"]),
                                "last update (IST)": ist(o["last_update"])} for o in rows])
            b1, b2, b3, b4 = st.columns([5, 1.8, 1.2, 0.9], vertical_alignment="bottom")
            b1.markdown(f"<div class='tb-title'>Orders<span>{esc(data_span([h['created'] for o in s['orders'] for h in o['history']], 'IO orders'))} "
                        f"'Not in SOP' errors are listed first. NEW = changed in MongoDB in the last {NEW_MINUTES} min."
                        "</span></div>", unsafe_allow_html=True)
            export = b2.selectbox("Download", ["Table rows", "Every status change"], key="o_export",
                                  help="Table rows = one row per order (latest status). Every status change = the full "
                                       "MongoDB history of these orders within the date range.")
            if export == "Table rows":
                out = df
            else:
                out = pd.DataFrame([{"orderId": o["orderId"], "time (IST)": ist(h["created"], "%d-%b-%Y %H:%M:%S"),
                                     "status": h["status"], "orderType": h.get("orderType"), "stack": h.get("stack"),
                                     "csiAppId": h.get("csiAppId"), "message": h.get("message")}
                                    for o in rows for h in o["history"] if in_period([h["created"]], start, end)])
            downloads([b3, b4], out, "io_orders" if export == "Table rows" else "io_order_history", plabel)

            def msg(o):
                return o["last_error"] if o["status"] == "ERROR" else o["message"]

            cols = [
                ("Order ID", "minmax(130px,1.1fr)",
                 lambda o: two(f"<span class='pt-id'>{esc(o['orderId'][:8])}</span>"
                               + ("<span class='pt-new'>NEW</span>" if is_new(o["last_update"]) else ""),
                               f"{ist(o['last_update'], '%d-%b %H:%M')} IST"), lambda o: o["orderId"]),
                ("Status", "minmax(108px,.8fr)", lambda o: pill(o["status"], STATUS_COLORS.get(o["status"], GREY)),
                 lambda o: o["status"]),
                ("Order type", "minmax(112px,.85fr)", lambda o: f"<span class='pt-main'>{esc(o['orderType'] or '–')}</span>",
                 lambda o: o["orderType"]),
                ("Stack / CSI app", "minmax(120px,1fr)", lambda o: two(esc(o["stack"] or "–"), f"CSI {esc(o['csiAppId'])}"),
                 lambda o: o["stack"]),
                ("Error category", "minmax(150px,1.15fr)",
                 lambda o: pill("Not in SOP", AMBER, tag=True)
                 if o["error_category"] == "Not in SOP" else f"<span class='pt-main'>{esc(o['error_category'] or '–')}</span>",
                 lambda o: o["error_category"]),
                ("Message", "minmax(200px,2.6fr)", lambda o: ell(msg(o)), lambda o: msg(o)),
                ("Attempts", "minmax(80px,.5fr)", lambda o: f"<span class='pt-main'>{esc(o['attempts'])}</span>",
                 lambda o: o["attempts"]),
                ("Created (IST)", "minmax(120px,.9fr)", lambda o: f"<span class='pt-main'>{ist(o['first_seen'], '%d-%b %H:%M')}</span>",
                 lambda o: o["first_seen"]),
            ]
            picked = ptable("orders", rows, cols, lambda o: o["orderId"],
                            empty_text="No orders match these filters.")
            if picked:
                st.session_state["pending_order"] = picked
                st.rerun(scope="app")

        orders_table()

        st.markdown("<div class='dd-h'>Order drill-down</div><div class='dd-s'>Status history (MongoDB), the incident for its "
                    "error (ServiceNow), order spec and the service-by-service logs (Splunk) of one order. Clicking an order in the "
                    "table also opens its pop-up: the order, its tracker, the AI diagnosis and the analysis.</div>",
                    unsafe_allow_html=True)
        s_o = get_snapshot()
        labels = {o["orderId"]: f"{o['orderId'][:8]}  |  {o['status']}  |  {o['error_category'] or o['orderType']}"
                                + ("  |  NEW" if is_new(o["last_update"]) else "") for o in s_o["orders"]}
        pending = st.session_state.pop("pending_order", None)
        if pending in labels:
            st.session_state["order_pick"] = pending
        if st.session_state.get("order_pick") not in labels:
            st.session_state["order_pick"] = None
        pc1, pc2 = st.columns([5, 1], vertical_alignment="bottom")
        pick = pc1.selectbox("Select an order", list(labels), format_func=lambda x: labels[x], key="order_pick",
                             placeholder="Choose an order...")
        if pc2.button("Open pop-up", icon=":material/open_in_new:", key="order_pop_btn", disabled=not pick,
                      use_container_width=True):
            st.session_state["pending_order"] = pick          # opened by the next run, with the live refresh paused
            st.rerun(scope="app")
        if pending in labels:
            open_popup("order", pending, st.session_state.pop("pending_page", 0))
        if pick:
            order = next(o for o in s_o["orders"] if o["orderId"] == pick)
            rel = analytics.incidents_for(order, s_o["incidents"])
            c1, c2 = st.columns(2)
            with c1:
                st.markdown("**Status history (MongoDB)**")
                st.dataframe(pd.DataFrame([{"time (IST)": ist(h["created"]), "status": h["status"],
                                            "message": h["message"]} for h in order["history"]]),
                             hide_index=True, use_container_width=True)
                with st.expander("Order spec"):
                    last = order["history"][-1]
                    st.code(f"base64 : {last.get('spec') or ''}\ndecoded: {last.get('spec_text') or ''}", language="text")
            with c2:
                st.markdown("**ServiceNow incident for this order's error**")
                if rel:
                    st.dataframe(pd.DataFrame([{**{k: i[k] for k in ("number", "priority", "state", "assignment_group",
                                                                     "short_description")},
                                                "found": incident_match.how_text(i)} for i in rel]),
                                 hide_index=True, use_container_width=True)
                else:
                    st.caption("No open incident has this order's error in its short description.")

            st.markdown("**Service-by-service logs (Splunk)**")
            with st.spinner("Searching Splunk for this order's logs ..."):
                logs, src = cached_logs(order["orderId"])
            st.caption(f"Source: {src}  -  [open this search in Splunk Web]({splunk_client.web_link(order['orderId'])})")
            if logs:
                ldf = pd.DataFrame([{"time (IST)": ist(analytics.parse_utc(e.get("timestamp")), "%d-%b %H:%M:%S.%f")[:-3],
                                     **{k: e.get(k, "") for k in ("level", "service", "operation", "direction", "status",
                                                                 "message", "exception")}}
                                    for e in logs])
                st.dataframe(ldf.style.apply(lambda r: ["background-color:rgba(239,68,68,.28)" if r["level"] == "ERROR" else
                                                        "background-color:rgba(245,158,11,.22)" if r["level"] == "WARN" else ""
                                                        for _ in r], axis=1),
                             hide_index=True, use_container_width=True, height=320)
            else:
                st.caption("No log events found for this order.")


# ================================================================ APPDYNAMICS
if PAGE == "AppDynamics Alerts":                 # only the page on screen is built (speed)
    with tab_appd:
        @st.fragment(run_every=REFRESH)
        def appd_table():
            s = get_snapshot()
            ak = s["alert_kpis"]
            kpi_row(st, [("Open alerts", ak["open"], AMBER), ("Critical", ak["critical_open"], RED),
                         ("Warnings", ak["warning_open"], BLUE), ("Affected applications", ak["affected_apps"], PURPLE),
                         ("Other events (60 min)", ak["events_last_60m"], NAVY)])
            with st.expander("Alert activity - events per minute (live, last 60 min)"):
                d = alert_activity(s["events"])
                if d["events"].sum() == 0:
                    empty("No AppDynamics events in the last 60 minutes", 200)
                else:
                    fig = px.bar(d, x="time", y="events", color="severity", color_discrete_map=SEV_COLORS)
                    fig.update_traces(hovertemplate="%{x|%H:%M}  %{y}<extra></extra>")
                    show(style(fig, 220, legend=True))
            st.markdown("<div class='sec-h'>Alerts</div>", unsafe_allow_html=True)
            custom = st.session_state.get("a_period") == "Custom dates"
            tc = st.columns([2.8, 1.9, 1.9, 1.6] + ([1.9] if custom else []), vertical_alignment="bottom")
            search = tc[0].text_input(":material/search: Search", key="a_search",
                                      placeholder="Alert ID, application, tier, node or health rule")
            sev_f = tc[1].multiselect(":material/priority_high: Severity", ["Critical", "Warning", "Info"], key="a_sev")
            state_f = tc[2].multiselect(":material/filter_list: State", ["OPEN", "CLOSED", "EVENT"], key="a_state")
            start, end, plabel = period_filter([tc[3], tc[4] if custom else tc[3]], "a_period")
            q = (search or "").lower()
            rows = [a for a in s["alerts"] if (not sev_f or a["severity"] in sev_f) and (not state_f or a["state"] in state_f)
                    and in_period([e["t"] for e in a["events"]], start, end)
                    and (not q or q in " ".join(str(a.get(k) or "") for k in
                                                ("alert_id", "application", "tier", "node", "health_rule", "kind")).lower())]
            df = pd.DataFrame([{"alert id": a["alert_id"], "state": a["state"], "severity": a["severity"],
                                "application": a["application"], "tier": a["tier"], "node": a["node"],
                                "alert type": a["kind"], "health rule": a["health_rule"],
                                "lifecycle": a["lifecycle"], "last update (IST)": ist(a["last_update"])} for a in rows])
            b1, b2, b3, b4 = st.columns([5, 1.8, 1.2, 0.9], vertical_alignment="bottom")
            b1.markdown(f"<div class='tb-title'>{len(rows)} alert(s)<span>"
                        f"{esc(data_span([e['t'] for a in s['alerts'] for e in a['events']], 'AppDynamics events'))} "
                        f"NEW = changed in AppDynamics in the last {NEW_MINUTES} min.</span></div>", unsafe_allow_html=True)
            export = b2.selectbox("Download", ["Table rows", "Every event"], key="a_export",
                                  help="Table rows = one row per alert. Every event = each AppDynamics event of these "
                                       "alerts (open, upgrade, downgrade, close) within the date range.")
            if export == "Table rows":
                out = df.assign(**{"first seen (IST)": [ist(a["first_seen"]) for a in rows],
                                   "summary": [a["summary"] for a in rows]}) if rows else df
            else:
                out = pd.DataFrame([{"alert id": a["alert_id"], "time (IST)": ist(e["t"], "%d-%b-%Y %H:%M:%S"),
                                     "status": e["alert_status"], "event type": e["event_type"], "severity": e["severity"],
                                     "application": a["application"], "tier": a["tier"], "node": a["node"],
                                     "summary": e["summary"], "event id": e["event_id"]}
                                    for a in rows for e in a["events"] if in_period([e["t"]], start, end)])
            downloads([b3, b4], out, "appd_alerts" if export == "Table rows" else "appd_events", plabel)
            state_c = {"OPEN": RED, "CLOSED": GREEN, "EVENT": BLUE}
            cols = [
                ("Alert ID", "minmax(120px,.9fr)",
                 lambda a: two(f"<span class='pt-id'>{esc(a['alert_id'])}</span>"
                               + ("<span class='pt-new'>NEW</span>" if is_new(a["last_update"]) else ""),
                               f"{ist(a['last_update'], '%d-%b %H:%M')} IST"), lambda a: str(a["alert_id"])),
                ("Severity", "minmax(110px,.8fr)",
                 lambda a: f"<span class='pt-sev' style='color:{SEV_COLORS.get(a['severity'], GREY)}'>{esc(a['severity'])}</span>",
                 lambda a: {"Critical": 0, "Warning": 1, "Info": 2}.get(a["severity"], 3)),
                ("State", "minmax(104px,.75fr)", lambda a: pill(a["state"], state_c.get(a["state"], GREY)),
                 lambda a: a["state"]),
                ("Application / Tier", "minmax(180px,1.5fr)", lambda a: two(esc(a["application"]), esc(a["tier"])),
                 lambda a: f"{a['application']}/{a['tier']}"),
                ("Node", "minmax(90px,.6fr)", lambda a: f"<span class='pt-main'>{esc(a['node'] or '–')}</span>",
                 lambda a: a["node"]),
                ("Health rule", "minmax(200px,2.2fr)", lambda a: ell(a["health_rule"], "pt-link"),
                 lambda a: a["health_rule"]),
                ("Alert type", "minmax(140px,1fr)", lambda a: two(esc(a["kind"] or "–"), esc(a.get("lifecycle") or "")),
                 lambda a: a["kind"]),
            ]
            picked = ptable("alerts", rows, cols, lambda a: a["alert_id"],
                            empty_text="No alerts match these filters.")
            if picked:
                st.session_state["pending_alert"] = picked
                st.rerun(scope="app")

        appd_table()

        st.markdown("<div class='dd-h'>Alert drill-down</div><div class='dd-s'>Details and event history of one alert, "
                    "and the AI explanation. Clicking an alert in the table also selects it here.</div>",
                    unsafe_allow_html=True)
        s_a = get_snapshot()
        alabels = {a["alert_id"]: f"{a['alert_id']}  |  {a['state']}  |  {a['severity']}  |  {a['application']}/{a['tier']}"
                                  + ("  |  NEW" if is_new(a["last_update"]) else "") for a in s_a["alerts"]}
        pending = st.session_state.pop("pending_alert", None)
        if pending in alabels:
            st.session_state["alert_pick"] = pending
            open_popup("alert", pending)
        if st.session_state.get("alert_pick") not in alabels:
            st.session_state["alert_pick"] = None
        apick = st.selectbox("Select an alert", list(alabels), format_func=lambda x: alabels[x], key="alert_pick",
                             placeholder="Choose an alert...")
        if apick:
            alert = next(a for a in s_a["alerts"] if a["alert_id"] == apick)
            st.markdown(
                "<div class='kv'>"
                f"<div><span>Alert type</span>{esc(alert['kind'])}</div>"
                f"<div><span>Health rule</span>{esc(alert['health_rule'] or '-')}</div>"
                f"<div><span>Application / tier / node</span>{esc(alert['application'])} / {esc(alert['tier'])} / "
                f"{esc(alert['node'])}</div>"
                f"<div><span>State · severity</span>{pill(alert['state'], {'OPEN': RED, 'CLOSED': GREEN, 'EVENT': BLUE}.get(alert['state'], GREY))}"
                f" <span class='pt-sev' style='display:inline;color:{SEV_COLORS.get(alert['severity'], GREY)}'>"
                f"{esc(alert['severity'])}</span></div>"
                f"<div><span>First seen</span>{ist(alert['first_seen'])} IST</div>"
                f"<div><span>Last update</span>{ist(alert['last_update'])} IST</div>"
                "</div>", unsafe_allow_html=True)
            if alert.get("link"):
                st.caption(f"AppDynamics link: {alert['link']}")
            st.markdown("**Event history of this alert**")
            st.dataframe(pd.DataFrame([{"time (IST)": ist(e["t"]), "status": e["alert_status"], "event type": e["event_type"],
                                        "severity": e["severity"], "summary": e["summary"], "event id": e["event_id"]}
                                       for e in alert["events"]]), hide_index=True, use_container_width=True)
            if st.button("AI explanation for this alert", type="primary"):
                ai_answer(f"ai_alert_{alert['alert_id']}", ai_engine.prepare_alert, alert, [])
            else:
                ai_box(f"ai_alert_{alert['alert_id']}")


# ================================================================ SERVICENOW
if PAGE == "ServiceNow Incidents":                 # only the page on screen is built (speed)
    with tab_snow:
        @st.fragment(run_every=REFRESH)
        def snow_table():
            s = get_snapshot()
            ik = s["incident_kpis"]
            kpi_row(st, [("Incidents", ik["total"], BLUE), ("Critical (P1) open", ik["critical_open"], RED),
                         ("High (P2) open", ik["high_open"], ORANGE), ("In progress", ik["in_progress"], PURPLE),
                         ("Unassigned", ik["unassigned_open"], AMBER)])
            orders_of = incident_match.orders_by_incident(s["incidents"], s["orders"])
            views = {"All": lambda i: True, "Open": lambda i: i["open"],
                     "P1 critical (open)": lambda i: i["open"] and i["p"] == "1",
                     "Unassigned (open)": lambda i: i["open"] and not i.get("assigned_to"),
                     "SLA at risk": lambda i: i["number"] in ik["sla_incidents"],
                     "Open – no failed order found": lambda i: i["open"] and not orders_of.get(i["number"])}
            st.markdown("<div class='sec-h'>Incidents</div>", unsafe_allow_html=True)
            custom = st.session_state.get("i_period") == "Custom dates"
            tc = st.columns([2.8, 1.9, 1.9, 1.6] + ([1.9] if custom else []), vertical_alignment="bottom")
            search = tc[0].text_input(":material/search: Search", key="i_search",
                                      placeholder="Incident number, order ID or description")
            view = tc[1].selectbox(":material/filter_list: Show", list(views), key="i_view")
            prio_f = tc[2].multiselect(":material/priority_high: Priority", sorted({i.get("priority") for i in s["incidents"]
                                                                                    if i.get("priority")}), key="i_prio")
            start, end, plabel = period_filter([tc[3], tc[4] if custom else tc[3]], "i_period")
            q = (search or "").lower()
            rows = [i for i in s["incidents"] if views[view](i) and in_period([i["updated_t"]], start, end)
                    and (not prio_f or i.get("priority") in prio_f)
                    and (not q or q in " ".join(str(i.get(k) or "") for k in
                                                ("number", "short_description", "assignment_group",
                                                 "assigned_to")).lower()
                                       or any(q in o["orderId"].lower() for o in orders_of.get(i["number"]) or []))]
            cols_out = ("number", "priority", "state", "assignment_group", "assigned_to", "category", "short_description")
            b1, b3, b4 = st.columns([7, 1.2, 0.9], vertical_alignment="bottom")
            note = (f" P1 incidents still New or unassigned for more than {analytics.SLA_P1_MINUTES} min. Orders at SLA "
                    f"risk: {s['order_kpis']['sla_at_risk']} (IO Orders page).") if view == "SLA at risk" else ""
            b1.markdown(f"<div class='tb-title'>{len(rows)} incident(s) · {esc(view)}<span>"
                        f"{esc(data_span([i['updated_t'] for i in s['incidents']], 'ServiceNow incidents (by last update)'))}"
                        f" NEW = created or changed in ServiceNow in the last {NEW_MINUTES} min.{esc(note)}</span></div>",
                        unsafe_allow_html=True)
            downloads([b3, b4], pd.DataFrame([{**{k: i.get(k) for k in cols_out},
                                               "failed orders": ", ".join(o["orderId"] for o in
                                                                          orders_of.get(i["number"]) or []),
                                               "updated (IST)": ist(i["updated_t"], "%d-%b %H:%M:%S"),
                                               "description": i.get("description")} for i in rows]),
                      "servicenow_incidents", plabel)
            state_c = {"New": PURPLE, "In Progress": AMBER, "On Hold": GREY, "Resolved": GREEN, "Closed": GREEN,
                       "Canceled": GREY}

            def who(i):
                name = i.get("assigned_to") or ""
                ini = "".join(w[0] for w in name.split()[:2]).upper() or "–"
                return (f"<span class='pt-who'><span class='pt-av'>{esc(ini)}</span>"
                        f"{esc(name) if name else '<span class=pt-mute>Unassigned</span>'}</span>")

            cols = [
                ("Number", "minmax(124px,.9fr)",
                 lambda i: two(f"<span class='pt-id'>{esc(i['number'])}</span>"
                               + ("<span class='pt-new'>NEW</span>" if is_new(i["updated_t"]) else ""),
                               f"{ist(i['updated_t'], '%d-%b %H:%M')} IST"), lambda i: i["number"]),
                ("Priority", "minmax(130px,.9fr)",
                 lambda i: pill(i.get("priority"), PRIORITY_COLORS.get(i.get("priority"), GREY),
                                solid=str(i.get("priority", "")).startswith("1")), lambda i: i.get("priority")),
                ("State", "minmax(120px,.85fr)", lambda i: pill(i.get("state"), state_c.get(i.get("state"), BLUE)),
                 lambda i: i.get("state")),
                ("Short description", "minmax(220px,2.4fr)",
                 lambda i: two(ell(i.get("short_description"), lines=1), failed_orders_text(orders_of.get(i["number"]),
                                                                                             i)),
                 lambda i: i.get("short_description")),
                ("Assignment group", "minmax(150px,1.1fr)",
                 lambda i: f"<span class='pt-main'>{esc(i.get('assignment_group') or '–')}</span>",
                 lambda i: i.get("assignment_group")),
                ("Assigned to", "minmax(160px,1.1fr)", who, lambda i: i.get("assigned_to") or ""),
                ("Category", "minmax(100px,.7fr)", lambda i: f"<span class='pt-main'>{esc(i.get('category') or '–')}</span>",
                 lambda i: i.get("category")),
            ]
            picked = ptable("incidents", rows, cols, lambda i: i["number"],
                            empty_text=f"No incidents in view '{view}'.")
            if picked:
                st.session_state["pending_incident"] = picked
                st.rerun(scope="app")
            c1, _ = st.columns([1, 1])
            with c1, st.container(border=True):
                st.markdown("<div class='sec'>Incidents by state</div>", unsafe_allow_html=True)
                if ik["by_state"]:
                    d = pd.DataFrame(list(ik["by_state"].items()), columns=["state", "incidents"])
                    fig = px.bar(d, x="state", y="incidents", text="incidents")
                    fig.update_traces(marker_color=BLUE, textposition="outside", cliponaxis=False)
                    show(style(fig, 240))
                else:
                    empty("No incidents yet", 240)

        snow_table()
        _pinc = st.session_state.pop("pending_incident", None)
        if _pinc:
            open_popup("incident", _pinc)


# ================================================================ AI ASSISTANT (agentic)
def status_text(meta):
    if meta.get("depth") == "instant":
        return f"Answered instantly from the live data ({meta.get('seconds', 0)} s)"
    n = meta.get("steps", 0)
    return (f"{n} tool{'s' if n != 1 else ''} used - {meta.get('depth', '')} question - {meta.get('seconds', '')} s "
            f"- {meta.get('model', '')}")


def rca_chat(q, snapshot):
    """'Generate RCA for order 3f9c2a1b' (or for an incident number) -> the RCA document, with the same events as
    agent.run plus ("pdf", (file name, bytes, error))."""
    t0 = time.time()
    agent.trace(f"Question received: {agent._clip(q, 160)}")
    o = rca.find_order(q, snapshot)
    if not o or o["status"] != "ERROR":
        yield "token", ("To generate an RCA document, name the failed IO order (its ID or first 8 characters) or its "
                        "ServiceNow incident number - for example: *Generate RCA for order 3f9c2a1b*." if not o else
                        f"Order `{o['orderId'][:8]}` has status **{o['status']}** - an RCA document is made for "
                        f"failed orders.")
        yield "meta", {"depth": "instant", "steps": 0, "seconds": round(time.time() - t0, 1), "model": "code"}
        return
    logs = cached_logs(o["orderId"])
    msgs, out = [], {}

    def job():
        try:
            out["r"] = rca.build(o, snapshot, lambda _oid: logs, progress=msgs.append)
        except Exception as e:                  # noqa: BLE001
            out["e"] = e

    th = threading.Thread(target=job, daemon=True)
    th.start()
    shown = 0
    while th.is_alive() or shown < len(msgs):
        while shown < len(msgs):
            yield "step", msgs[shown]
            shown += 1
        time.sleep(0.3)
    if "e" in out:
        raise out["e"]
    r = out["r"]
    pdf, err = make_pdf(r)
    yield "token", rca.to_markdown(r) + ("\n\n*Download the full RCA document (PDF) below.*" if pdf else "")
    yield "pdf", (f"{r['id']}.pdf", pdf, err)
    seconds = round(time.time() - t0, 1)
    agent.trace(f"Answer ready in {seconds} s (RCA document {r['id']}, model {agent.MODEL})")
    yield "meta", {"depth": "RCA document", "steps": len(msgs), "seconds": seconds, "model": agent.MODEL}


def show_steps(steps, meta):
    """The agent's steps under an answer, collapsed (like 'thinking' in a chat assistant)."""
    if not steps:
        return
    head = status_text(meta) if meta else f"{len(steps)} steps"
    with st.expander(head):
        for x in steps:
            st.markdown(f"- {x}")


# AI Assistant: suggestion cards and capabilities - each one asks the EXISTING assistant (agent.run / RCA) a question
AI_SUGGEST = [("order", "Order Analysis", "Why did the latest IO orders fail?",
               "Which IO orders failed most recently, and why did they fail?"),
              ("health", "Service Health", "Current health of services and tiers",
               "What is the current service health, and which tiers are alerting?"),
              ("incident", "Incident Insights", "Open incidents, priority and SLA",
               "Which ServiceNow incidents are open, and which are at SLA risk?"),
              ("fix", "Troubleshooting Assistance", "How to fix the most common failure",
               "What is the most common IO order failure, and how do I fix it according to the SOP?")]
AI_CAPABILITIES = [("Live data answers", "Counts, lists and status of orders, alerts and incidents from the store.",
                    "How many IO orders failed today and what are their error categories?"),
                   ("Failure diagnosis", "Explains a failed order from its Splunk logs, incident and the SOP.",
                    "Why did the most recent failed IO order fail and how do I fix it?"),
                   ("Approved fix steps", "Finds the approved SOP resolution steps for an error.",
                    "What are the SOP resolution steps for a VRAA100 error?"),
                   ("Service health", "Explains AppDynamics alerts and which tiers are affected.",
                    "Which AppDynamics alerts are open and what do they mean?"),
                   ("Incident insights", "Open incidents, priorities, assignment and SLA risk.",
                    "Which P1 incidents are unassigned or at SLA risk?"),
                   ("RCA document", "Builds the RCA document (PDF) for a failed order.",
                    "Generate RCA for the most recent failed order")]
AI_CHIP = {"order": "Order analysis", "health": "Service health", "incident": "Incident insights",
           "fix": "Troubleshooting"}
AI_ICONS = {"order": ":material/shopping_cart:", "health": ":material/monitor_heart:", "incident": ":material/description:",
            "fix": ":material/build:"}


def _ai_ask(question):
    """Send a question to the assistant exactly like typing it in the chat box."""
    if st.session_state.get("ai_busy"):
        return
    st.session_state["ai_view"] = "chat"
    st.session_state["pending_q"] = question
    st.session_state["ai_busy"] = True


def _ai_new_chat():
    st.session_state["chat"] = []
    st.session_state["conv_id"] = None
    st.session_state["ai_view"] = "chat"


def _ai_open(conv_id):
    conv = st.session_state["convs"].get(conv_id)
    if conv and not st.session_state.get("ai_busy"):
        st.session_state["chat"] = list(conv["messages"])
        st.session_state["conv_id"] = conv_id
        st.session_state["ai_view"] = "chat"


def _ai_save():
    """Keep the current conversation in this session's Recent chats (real conversations only, nothing invented)."""
    chat = st.session_state["chat"]
    if not chat:
        return
    cid = st.session_state.get("conv_id")
    if not cid:
        cid = f"c{time.time_ns()}"
        st.session_state["conv_id"] = cid
        st.session_state["convs"][cid] = {"t": analytics.now_utc(), "title": agent._clip(chat[0]["content"], 46)}
    st.session_state["convs"][cid]["messages"] = list(chat)


if PAGE == "AI Assistant":                 # only the page on screen is built (speed)
    with tab_ai:
        st.session_state.setdefault("chat", [])
        st.session_state.setdefault("ai_busy", False)
        st.session_state.setdefault("pending_q", None)
        st.session_state.setdefault("convs", {})
        st.session_state.setdefault("conv_id", None)
        st.session_state.setdefault("ai_view", "chat")
        busy = st.session_state["ai_busy"]
        side, main = st.columns([1, 3.4], gap="medium")

        with side, st.container(key="aiside"):
            st.markdown("<div class='ai-brand'><div class='ai-logo'><svg viewBox='0 0 24 24'><path d='M12 2l2.4 5.6L20 10l-5.6 "
                        "2.4L12 18l-2.4-5.6L4 10l5.6-2.4z'/></svg></div><div><b>IO AI Assistant</b><span>IO Service Health"
                        "</span></div></div>", unsafe_allow_html=True)
            st.button("New chat", icon=":material/add:", key="ai_new", use_container_width=True, type="primary",
                      disabled=busy, on_click=_ai_new_chat)
            st.button("Explore capabilities", icon=":material/explore:", key="ai_explore", use_container_width=True,
                      disabled=busy, on_click=lambda: st.session_state.update(ai_view="capabilities"))
            convs = sorted(st.session_state["convs"].items(), key=lambda kv: kv[1]["t"], reverse=True)
            today = analytics.now_utc().astimezone(IST).date()
            groups = {}
            for cid, cv in convs:
                d = cv["t"].astimezone(IST).date()
                groups.setdefault("Today" if d == today else "Yesterday" if (today - d).days == 1 else "Older", []).append(
                    (cid, cv))
            st.markdown("<div class='ai-recent'>Recent chats</div>", unsafe_allow_html=True)
            if not convs:
                st.markdown("<div class='ai-none'>Your conversations appear here.</div>", unsafe_allow_html=True)
            for g in ("Today", "Yesterday", "Older"):
                if g not in groups:
                    continue
                st.markdown(f"<div class='ai-group'>{g}</div>", unsafe_allow_html=True)
                for cid, cv in groups[g]:
                    with st.container(key=("aiconvon_" if cid == st.session_state["conv_id"] else "aiconv_") + cid):
                        st.button(cv["title"], key="aiopen_" + cid, use_container_width=True, disabled=busy,
                                  on_click=_ai_open, args=(cid,))

        with main, st.container(key="aimain"):
            st.markdown(f"<div class='ai-head'><b>IO AI Assistant</b><span class='ai-model'>{esc(agent.MODEL)} · on-prem Ollama"
                        f"</span></div>", unsafe_allow_html=True)
            chat_area = st.container()
            if st.session_state["ai_view"] == "capabilities" and not st.session_state["pending_q"]:
                with chat_area:
                    st.markdown("<div class='ai-welcome'><h2>What the assistant can do</h2><p>Pick one to ask it now.</p>"
                                "</div>", unsafe_allow_html=True)
                    cols = st.columns(3)
                    for n, (title, desc, question) in enumerate(AI_CAPABILITIES):
                        with cols[n % 3], st.container(key=f"aicard_cap{n}"):
                            st.markdown(f"<div class='ai-card'><b>{esc(title)}</b><span>{esc(desc)}</span>"
                                        f"<em>“{esc(question)}”</em></div>", unsafe_allow_html=True)
                            st.button(title, key=f"aicap_{n}", on_click=_ai_ask, args=(question,), disabled=busy)
            elif not st.session_state["chat"] and not st.session_state["pending_q"]:
                with chat_area:
                    st.markdown("<div class='ai-welcome'><h2>How can I assist you today?</h2><p>Ask about IO orders, "
                                "AppDynamics alerts, ServiceNow incidents and the SOP.</p></div>", unsafe_allow_html=True)
                    with st.container(key="aichips"):
                        for n, (ic, title, desc, question) in enumerate(AI_SUGGEST):
                            st.button(AI_CHIP.get(ic, title), icon=AI_ICONS[ic], key=f"aisug_{n}", on_click=_ai_ask,
                                      args=(question,), disabled=busy, help=question)
            else:
                with chat_area:
                    for m in st.session_state["chat"]:
                        with st.chat_message(m["role"]):
                            if m["role"] == "assistant":
                                show_steps(m.get("steps"), m.get("meta"))
                            st.markdown(m["content"])
                            show_sources(m.get("sources"))
                            if m.get("pdf"):
                                name, pdf, err = m["pdf"]
                                if pdf:
                                    st.download_button(f"Download {name}", pdf, file_name=name, mime="application/pdf",
                                                       icon=":material/download:", key=f"rca_dl_{name}_{id(m)}")
                                elif err:
                                    st.warning(err)

            # the input is drawn below the conversation and is DISABLED while the agent is working
            q = st.chat_input("Ask anything about your operations…", disabled=busy, key="ai_input")
            if not st.session_state["chat"] and not st.session_state["pending_q"]:
                st.markdown("<div class='ai-hint'>Enter to send · Shift + Enter for a new line · answers use the live data, "
                            "Splunk logs and the approved SOP</div>", unsafe_allow_html=True)
            if q and not busy:
                _ai_ask(q)
                st.rerun()

        if st.session_state["pending_q"]:
            if st.session_state.get("ai_view") != "chat":
                st.session_state["ai_view"] = "chat"
            q = st.session_state["pending_q"]
            with chat_area:
                with st.chat_message("user"):
                    st.markdown(q)
                with st.chat_message("assistant"):
                    answer, srcs, steps, meta, pdf = "", [], [], {}, None
                    try:
                        status = st.status("Thinking...", expanded=True)
                        box = st.empty()
                        run = rca_chat(q, get_snapshot()) if rca.RCA_WORDS.search(q) else \
                            agent.run(q, st.session_state["chat"], get_snapshot(), cached_logs)
                        for kind, value in run:
                            if kind == "step":
                                value = f"{ist(analytics.now_utc(), '%H:%M:%S')}  {value}"
                                steps.append(value)
                                status.write(value)
                                status.update(label=value)
                            elif kind == "token":
                                answer += value
                                box.markdown(answer + " ▌")
                            elif kind == "sources":
                                srcs = value
                            elif kind == "meta":
                                meta = value
                            elif kind == "pdf":
                                pdf = value
                        box.markdown(answer)
                        status.update(label=status_text(meta), state="complete", expanded=False)
                        show_sources(srcs)
                        st.session_state["chat"] += [{"role": "user", "content": q},
                                                     {"role": "assistant", "content": answer, "sources": srcs,
                                                      "steps": steps, "meta": meta, "pdf": pdf}]
                        _ai_save()
                    except Exception as e:                  # never show a Python traceback to the audience
                        agent.record(ok=False)
                        st.error(f"The agent stopped unexpectedly ({type(e).__name__}: {e}). Please ask again.")
                    finally:
                        st.session_state["pending_q"] = None
                        st.session_state["ai_busy"] = False
            st.rerun()


# ================================================================ AI AGENT (what the background AI agent is doing)
if PAGE == "AI Agent":                 # only the page on screen is built (speed)
    with tab_agent:
        @st.fragment(run_every=REFRESH_AGENT)
        def agent_page():
            ai_agent_page()

        agent_page()
        no_order_incidents_box()
        platform_health_box()
