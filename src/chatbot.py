"""
Motherson Investment Intelligence — Chatbot v7 (cloud-only, Gemini)

Changes in v7:
  - Removed Ollama support (cloud deployment only)
  - Added Gemini 2.5 Flash integration
  - Fixed greeting handler (hi/hello/namaste/hallo)
  - Fixed range queries ("FY X to FY Y", "2025-2030")
  - Fixed "general" intent falsely asking for FY
  - Added description keyword search (cooling, pump, etc.)
  - Removed dead code (YEAR_PRESENT_RE, unreachable elif)
  - Fixed \b double-escape bug
  - Updated SCHEMA to reflect row_id as PK
"""

import hashlib
import logging
import os
import re
from collections import deque

# Use logging — Streamlit Cloud captures logging better than print()
_log = logging.getLogger(__name__)

import pandas as pd
import requests
from sqlalchemy import text

# Gemini SDK (cloud only)
try:
    import google.generativeai as genai
    _GEMINI_SDK_AVAILABLE = True
except ImportError:
    _GEMINI_SDK_AVAILABLE = False


# ── CONSTANTS ──────────────────────────────────────────────
VALID_COMPANIES  = {"SMP", "SMRC", "MDRSC", "Other"}
VALID_REGIONS    = {
    "Germany & EE", "China", "LATAM", "Iberica",
    "France & North Africa", "Mexico", "USA"
}
VALID_CATEGORIES = {
    "Customer projects new", "Customer projects repeat",
    "Expansion", "Rationalization", "Replacement",
    "Environment, Health & Safety (EHS)", "Others", "Unknown"
}
KNOWN_CUSTOMERS = [
    "bmw", "mercedes", "volkswagen", "vw", "daimler", "audi",
    "ford", "toyota", "renault", "stellantis", "volvo", "hyundai",
    "kia", "porsche", "fca", "peugeot", "opel", "seat", "skoda",
    "jaguar", "land rover", "mini", "fiat", "chrysler", "jeep",
    "chery", "faw", "geely", "byd", "nio",
]
REGION_MAP = {
    "germany": "Germany & EE",   "deutschland": "Germany & EE",
    "china": "China",            "latam": "LATAM",
    "latin america": "LATAM",    "iberica": "Iberica",
    "spain": "Iberica",          "portugal": "Iberica",
    "mexico": "Mexico",          "usa": "USA",
    "america": "USA",            "france": "France & North Africa",
    "north africa": "France & North Africa",
    "africa": "France & North Africa",
    "hungary": "Germany & EE",   "poland": "Germany & EE",
    "czech": "Germany & EE",     "romania": "Germany & EE",
    "serbia": "Germany & EE",    "slovakia": "Germany & EE",
}
CATEGORY_MAP = {
    "ehs":             "Environment, Health & Safety (EHS)",
    "health":          "Environment, Health & Safety (EHS)",
    "safety":          "Environment, Health & Safety (EHS)",
    "environment":     "Environment, Health & Safety (EHS)",
    "expansion":       "Expansion",
    "rationalization": "Rationalization",
    "rationalisation": "Rationalization",
    "replacement":     "Replacement",
    "new customer":    "Customer projects new",
    "repeat customer": "Customer projects repeat",
}

# FY token → DB column mapping
FY_COL_MAP = {
    "this year":     "budget_fy_2526", "is saal":      "budget_fy_2526",
    "dieses jahr":   "budget_fy_2526", "aktuell":      "budget_fy_2526",
    "current":       "budget_fy_2526", "abhi":         "budget_fy_2526",
    "2526":          "budget_fy_2526", "2025":         "budget_fy_2526",
    "2025/26":       "budget_fy_2526", "fy2526":       "budget_fy_2526",
    "fy 2025":       "budget_fy_2526", "fy2025":       "budget_fy_2526",
    "fy 2025/26":    "budget_fy_2526",
    "next year":     "budget_fy_2627", "agla saal":    "budget_fy_2627",
    "nächstes":      "budget_fy_2627", "nächste":      "budget_fy_2627",
    "2627":          "budget_fy_2627", "2026":         "budget_fy_2627",
    "2026/27":       "budget_fy_2627", "fy2627":       "budget_fy_2627",
    "fy 2026":       "budget_fy_2627", "fy2026":       "budget_fy_2627",
    "fy 2026/27":    "budget_fy_2627",
    "going forward": "plan_fy_2728",   "forward":      "plan_fy_2728",
    "future":        "plan_fy_2728",   "aage":         "plan_fy_2728",
    "zukunft":       "plan_fy_2728",
    "2728":          "plan_fy_2728",   "2027":         "plan_fy_2728",
    "2027/28":       "plan_fy_2728",   "fy 2027":      "plan_fy_2728",
    "2829":          "plan_fy_2829",   "2028":         "plan_fy_2829",
    "2028/29":       "plan_fy_2829",   "fy 2028":      "plan_fy_2829",
    "2930":          "plan_fy_2930",   "2029":         "plan_fy_2930",
    "2029/30":       "plan_fy_2930",   "fy 2029":      "plan_fy_2930",
    # 5-year signals
    "5y":            "total_5y_k_eur", "5year":        "total_5y_k_eur",
    "5 year":        "total_5y_k_eur", "five year":    "total_5y_k_eur",
    "all year":      "total_5y_k_eur", "all years":    "total_5y_k_eur",
    "across all":    "total_5y_k_eur", "whole":        "total_5y_k_eur",
    "full 5":        "total_5y_k_eur", "poora":        "total_5y_k_eur",
    "panch saal":    "total_5y_k_eur", "5-year":       "total_5y_k_eur",
    "full plan":     "total_5y_k_eur",
}

# True 5-year total = sum of all 5 annual budget columns
TRUE_5Y_SQL = """
    SELECT
        SUM(budget_fy_2526 + budget_fy_2627 + plan_fy_2728 + plan_fy_2829 + plan_fy_2930)
        AS total_5y_k_eur
    FROM investment_budget
"""

BUDGET_COLS = {
    "budget_fy_2526","budget_fy_2627","plan_fy_2728",
    "plan_fy_2829","plan_fy_2930","total_5y_k_eur",
    "budget_k_eur","total_k_eur","amount_k_eur",
    "avg_budget_k_eur","budget_eur_2526","budget_eur_2627",
}

# Intents that are STRUCTURAL → never ask year, use count/5y
STRUCTURAL_INTENTS = {
    "count_total", "count_by", "list_detail", "greeting",
    "by_company_count", "by_region_count", "average",
    "cashflow", "tangible_split", "by_category", "by_fiscal_year",
    "count_plants", "count_regions", "description_search",
    "category_funding_relationship", "funding_distribution",
}


# ── UTILITY ────────────────────────────────────────────────

def format_large_number(value_k, currency_fmt: str = "us") -> str:
    """Format a k-EUR value with US or EU numeric separators."""
    try:
        v = float(value_k) * 1000
    except Exception:
        return str(value_k)
    if abs(v) >= 1_000_000_000:
        result = f"€ {v/1_000_000_000:,.2f}B"
    elif abs(v) >= 1_000_000:
        result = f"€ {v/1_000_000:,.2f}M"
    elif abs(v) >= 1_000:
        n = v / 1_000
        result = f"€ {n:,.0f}K" if n == int(n) else f"€ {n:,.1f}K"
    else:
        result = f"€ {v:,.2f}"
    if currency_fmt == "eu":
        result = result.replace(",", "§").replace(".", ",").replace("§", ".")
    return result

def fmt(v, currency_fmt: str = "us") -> str:
    return format_large_number(v, currency_fmt)

def format_decimal(value, currency_fmt: str = "us", decimals: int = 1) -> str:
    result = f"{float(value):,.{decimals}f}"
    if currency_fmt == "eu":
        result = result.replace(",", "§").replace(".", ",").replace("§", ".")
    return result

def format_count(value, currency_fmt: str = "us") -> str:
    try:
        result = f"{int(value):,}"
    except (TypeError, ValueError, OverflowError):
        return str(value)
    return result.replace(",", ".") if currency_fmt == "eu" else result

# Columns that are pure counts — must NEVER be formatted as currency
_COUNT_COLS = {
    "count", "investment_count", "total_investments", "project_count",
    "plant_count", "region_count", "company_count",
}

def format_df_for_display(df: pd.DataFrame, currency_fmt: str = "us") -> pd.DataFrame:
    if df is None or df.empty:
        return df
    out = df.copy()
    for col in out.columns:
        col_l = col.lower()
        # Skip pure count columns — they are integers, not currency values
        if col_l in _COUNT_COLS or col_l.endswith("_count"):
            continue
        if col_l in BUDGET_COLS or any(
            x in col_l for x in ["budget","plan","total","amount","_eur","avg_"]
        ):
            if pd.to_numeric(out[col], errors="coerce").notna().any():
                out[col] = out[col].apply(
                    lambda x: format_large_number(x, currency_fmt) if pd.notna(x) else ""
                )
    return out

def _fy_label(fc: str, lang: str) -> str:
    labels = {
        "budget_fy_2526": "FY 2025/26",
        "budget_fy_2627": "FY 2026/27",
        "plan_fy_2728":   "FY 2027/28",
        "plan_fy_2829":   "FY 2028/29",
        "plan_fy_2930":   "FY 2029/30",
        "total_5y_k_eur": {
            "english":  "5-year total (2025–2030)",
            "hindi":    "5 साल का कुल (2025–2030)",
            "hinglish": "5 saal ka total (2025–2030)",
            "german":   "5-Jahres-Gesamt (2025–2030)",
        },
    }
    val = labels.get(fc, fc)
    if isinstance(val, dict):
        return val.get(lang, val.get("english", "5-year total"))
    return val


# ── LANGUAGE DETECTION (per message) ───────────────────────

HINDI_RE     = re.compile(r'[\u0900-\u097F]')
GERMAN_WORDS = {
    # Only words that are EXCLUSIVELY German — never appear in English
    "was","ist","wie","viel","gesamt","unternehmen","investition",
    "welche","welcher","nächste","nächstes","dieses","wieviel",
    "zeige","zeig","höchste","niedrigste","anzahl","zukunft",
    "firma","gibt","projekte","viele","vergleich","zwischen",
    "gesamtbudget","investitionen","bitte","zeigen","alle",
    "welches","wieviele","geschäftsjahr","laufendes",
    "hallo",
}
HINGLISH_WORDS = {
    "kitna","kitne","batao","bata","karo","kya","hai","hain",
    "ka","ke","ki","mein","se","aur","nahi","sab","dikhao",
    "bhai","yaar","ginti","sabse","zyada","saal","paisa",
    "dikha","compare","kaun","konsa","poora","kul","lagao",
    "namaste","namaskar",
}

def detect_lang(text: str) -> str:
    """Detect language of THIS message — not locked to session."""
    if HINDI_RE.search(text):        return "hindi"
    words = set(text.lower().split())
    if words & GERMAN_WORDS:         return "german"
    if words & HINGLISH_WORDS:       return "hinglish"
    return "english"


# ── GREETING DETECTION (Fix #3) ────────────────────────────

GREETING_PATTERNS = [
    r'^hi+\s*!*\s*$',            # hi, hii, hiii
    r'^hello+\s*!*\s*$',         # hello, helloo
    r'^hey+\s*!*\s*$',           # hey, heyy
    r'^yo+\s*!*\s*$',
    r'^namaste+\s*!*\s*$',
    r'^namaskar+\s*!*\s*$',
    r'^hallo+\s*!*\s*$',         # German
    r'^good\s*(morning|afternoon|evening|day|night)\s*!*\s*$',
    r'^greetings+\s*!*\s*$',
    r'^guten\s*(tag|morgen|abend)\s*!*\s*$',  # German greeting
]

def is_greeting(q: str) -> bool:
    q_clean = q.lower().strip()
    return any(re.match(p, q_clean) for p in GREETING_PATTERNS)


# ── KEYWORD NORMALISER ─────────────────────────────────────

PHRASE_MAP = {
    "agla saal":           "next year",
    "is saal":             "this year",
    "wie viele":           "how many",
    "wie viel":            "total",
    "north africa":        "north africa",
    "land rover":          "land rover",
    "latin america":       "latam",
    "going forward":       "going forward",
    "capital expenditure": "capex",
    "all years":           "all years",
    "across all years":    "all years",
    "full 5-year":         "full 5 year",
    "full 5 year":         "full 5 year",
    "5-year plan":         "full 5 year",
    "fy 2025/26":          "2025/26",
    "fy 2026/27":          "2026/27",
    "fy 2027/28":          "2027/28",
    "fy 2028/29":          "2028/29",
    "fy 2029/30":          "2029/30",
    "fy2025/26":           "2025/26",
    "fy2026/27":           "2026/27",
    "zero budget":         "zero budget",
    "no budget":           "zero budget",
    "null budget":         "zero budget",
}
WORD_MAP = {
    "kitna":"total",     "kitne":"count",    "kul":"total",
    "batao":"show",      "dikhao":"show",    "dikha":"show",
    "sabse":"top",       "zyada":"highest",  "jyada":"highest",
    "saal":"year",       "agla":"next",      "paisa":"budget",
    "nivesh":"investment","ginti":"count",
    "gesamt":"total",    "unternehmen":"company","nach":"by",
    "firma":"company",   "anzahl":"count",   "viele":"count",
    "zukunft":"future",  "nächste":"next",   "dieses":"this",
    "zeige":"show",      "zwischen":"between","vergleich":"compare",
    "kaun":"which",      "konsa":"which",
    "compare":"compare", "vs":"vs",          "versus":"vs",
    "capex":"capex",     "capital":"capex",
    "forward":"going forward","future":"going forward","aage":"going forward",
    "spent":"actual",    "disbursed":"actual","utilized":"actual",
    "average":"avg",     "avg":"avg",        "mean":"avg",
    "durchschnitt":"avg",
    "gesamtbudget":"total budget",
    "investitionen":"investments",
    "zeig":"show",       "mir":"me",         "alle":"all",
    "null":"zero",       "keine":"no",
}

def normalise(text: str) -> str:
    t = text.lower().strip()
    for src, tgt in PHRASE_MAP.items():
        t = t.replace(src, tgt)
    for src, tgt in WORD_MAP.items():
        t = re.sub(r'\b' + re.escape(src) + r'\b', tgt, t)
    return t


# ── RANGE DETECTION (Fix #2) ───────────────────────────────

def detect_year_range(q_raw: str) -> bool:
    """
    Detect if the query asks for a multi-year range covering all 5 fiscal years.
    Returns True if we should treat this as a 5-year total query.

    Examples that should return True:
      - "investment for 2025-2030"
      - "investment for 2025 to 2030"
      - "FY 2025/26 to FY 2029/30"
      - "from FY 2025 through FY 2029"
      - "2025–2030" (en-dash)
    """
    ql = q_raw.lower().strip()

    # Pattern 1: "2025-2030" or "2025–2030" (any dash/en-dash/em-dash)
    if re.search(r'\b2025\s*[-–—]\s*2030\b', ql):
        return True

    # Pattern 2: "2025 to 2030" / "2025 through 2030"
    if re.search(r'\b2025\s+(?:to|through|till|until|thru)\s+2030\b', ql):
        return True

    # Pattern 3: "FY 2025/26 to FY 2029/30" (covers the full 5-year span)
    if re.search(r'fy\s*2025.{0,5}(?:to|through|till|until|thru|[-–—]).{0,10}fy\s*2029', ql):
        return True
    if re.search(r'2025/26.{0,5}(?:to|through|till|until|thru|[-–—]).{0,10}2029/30', ql):
        return True

    return False


# ── MULTILINGUAL REPLY TEMPLATES ───────────────────────────

def R(key: str, lang: str, **kwargs) -> str:
    templates = {
        "greeting": {
            "english":  (
                "Hi! 👋 I'm your **MTSL Intel** assistant. I can help with Motherson "
                "investment data — budgets, regions, companies, plants, customers, "
                "and cashflows.\n\n"
                "Try asking:\n"
                "- *\"Total budget for FY 2025/26\"*\n"
                "- *\"Top 5 plants by investment\"*\n"
                "- *\"Compare SMP vs SMRC\"*"
            ),
            "hindi":    (
                "नमस्ते! 👋 मैं आपका **MTSL Intel** सहायक हूँ। "
                "Motherson निवेश डेटा — बजट, क्षेत्र, कंपनियाँ, प्लांट, ग्राहक, और कैशफ्लो — "
                "में आपकी मदद कर सकता हूँ।\n\n"
                "इन्हें आज़माएँ:\n"
                "- *\"FY 2025/26 के लिए कुल बजट\"*\n"
                "- *\"शीर्ष 5 प्लांट निवेश के हिसाब से\"*\n"
                "- *\"SMP बनाम SMRC की तुलना\"*"
            ),
            "hinglish": (
                "Hi bhai! 👋 Main aapka **MTSL Intel** assistant hoon. "
                "Motherson investment data — budgets, regions, companies, plants, customers, "
                "aur cashflows ke baare mein help kar sakta hoon.\n\n"
                "Ye try karo:\n"
                "- *\"FY 2025/26 ka total budget\"*\n"
                "- *\"Top 5 plants investment ke hisaab se\"*\n"
                "- *\"SMP vs SMRC compare\"*"
            ),
            "german": (
                "Hallo! 👋 Ich bin Ihr **MTSL Intel** Assistent. Ich kann bei "
                "Motherson-Investitionsdaten helfen — Budgets, Regionen, Unternehmen, "
                "Werke, Kunden und Cashflows.\n\n"
                "Probieren Sie:\n"
                "- *\"Gesamtbudget für GJ 2025/26\"*\n"
                "- *\"Top 5 Werke nach Investition\"*\n"
                "- *\"SMP vs. SMRC vergleichen\"*"
            ),
        },
        "out_of_scope": {
            "english":  "I only answer questions about **Motherson investment data** — budgets, regions, companies, plants, customers and cashflows.",
            "hindi":    "मैं केवल **Motherson निवेश डेटा** के बारे में उत्तर दे सकता हूँ।",
            "hinglish": "Bhai, main sirf **Motherson investment data** ke baare mein bata sakta hoon!",
            "german":   "Ich beantworte nur Fragen zu **Motherson-Investitionsdaten**.",
        },
        "clarify_year": {
            "english":  (
                "Which fiscal year?\n"
                "- **FY 2025/26** — current year\n"
                "- **FY 2026/27** — next year\n"
                "- **FY 2027/28**\n"
                "- **FY 2028/29**\n"
                "- **FY 2029/30**\n"
                "- **Full 5-year total** (2025–2030)"
            ),
            "hindi":  (
                "कौन सा वित्त वर्ष?\n"
                "- **FY 2025/26** (चालू वर्ष)\n"
                "- **FY 2026/27** (अगला वर्ष)\n"
                "- **FY 2027/28**\n"
                "- **FY 2028/29**\n"
                "- **FY 2029/30**\n"
                "- **पूरे 5 साल का कुल** (2025–2030)"
            ),
            "hinglish": (
                "Kaun sa year bhai?\n"
                "- **FY 2025/26** (is saal)\n"
                "- **FY 2026/27** (agla saal)\n"
                "- **FY 2027/28**\n"
                "- **FY 2028/29**\n"
                "- **FY 2029/30**\n"
                "- **Poore 5 saal ka total** (2025–2030)"
            ),
            "german": (
                "Welches Geschäftsjahr?\n"
                "- **GJ 2025/26** — laufendes Jahr\n"
                "- **GJ 2026/27** — nächstes Jahr\n"
                "- **GJ 2027/28**\n"
                "- **GJ 2028/29**\n"
                "- **GJ 2029/30**\n"
                "- **Gesamter 5-Jahres-Plan** (2025–2030)"
            ),
        },
        "clarify_vague_total": {
            "english":  "Total of what?\n- **Budget** (pick a fiscal year)\n- **Count** of investments\n- **By region** or by company?\n\nExample: _'What is the total budget for FY 2025/26?'_",
            "hindi":    "कुल किसका? बजट (वर्ष चुनें), गिनती, या क्षेत्र/कंपनी द्वारा?",
            "hinglish": "Total kiska bhai? Budget (year batao), count, ya region/company ke hisaab se?",
            "german":   "Gesamt von was? Budget (Jahr wählen), Anzahl oder nach Region/Unternehmen?",
        },
        "clarify_vague_show": {
            "english":  "I can show investments filtered by:\n- **Region** (e.g. Germany, China)\n- **Company** (SMP, SMRC, MDRSC)\n- **Category** (Expansion, Replacement, EHS…)\n- **Customer** (BMW, Mercedes…)\n\nWhat would you like to filter by?",
            "hindi":    "निवेश फ़िल्टर करने के लिए बताएं — क्षेत्र, कंपनी, श्रेणी, या ग्राहक?",
            "hinglish": "Kaunse investments dikhaaun? Region, company, category ya customer — kuch batao!",
            "german":   "Nach was filtern — Region, Unternehmen, Kategorie oder Kunde?",
        },
        "no_actuals": {
            "english":  "**Actual spend data is not available** at the investment level.\n\nWhat IS available:\n- **Quarterly budgets**: Q2/Q3/Q4 FY2025 and Q1–Q4 FY2026\n- **Monthly cashflow**: try _'Show me monthly cashflow for FY 2025/26'_",
            "hindi":    "**वास्तविक व्यय डेटा उपलब्ध नहीं है।** त्रैमासिक बजट या मासिक कैशफ्लो उपलब्ध है।",
            "hinglish": "Actual spend data nahi hai bhai. Quarterly budget ya monthly cashflow dekh sakte hain!",
            "german":   "**Ist-Ausgaben sind nicht verfügbar.** Quartalsdaten und monatlicher Cashflow sind vorhanden.",
        },
        "no_status": {
            "english":  "**Investment status is not tracked** in this database.\n\nYou can filter by company, region, plant, category, or customer instead.",
            "hindi":    "**निवेश की स्थिति उपलब्ध नहीं है।** क्षेत्र, कंपनी या श्रेणी द्वारा फ़िल्टर करें।",
            "hinglish": "Status ka data nahi hai. Region, company ya category filter try karo!",
            "german":   "**Investitionsstatus ist nicht verfügbar.** Filtern nach Region, Unternehmen oder Kategorie möglich.",
        },
        "no_data": {
            "english":  "No data found. Try adding a company, region, or fiscal year.",
            "hindi":    "कोई डेटा नहीं मिला। कंपनी, क्षेत्र या वर्ष जोड़ें।",
            "hinglish": "Koi data nahi mila. Company, region ya year add karke try karo.",
            "german":   "Keine Daten gefunden. Bitte Unternehmen, Region oder Jahr angeben.",
        },
        "sql_error": {
            "english":  "Database error — try rephrasing your question.",
            "hindi":    "डेटाबेस त्रुटि। प्रश्न दोबारा पूछें।",
            "hinglish": "Database error aa gayi. Alag tarike se pucho.",
            "german":   "Datenbankfehler. Bitte anders formulieren.",
        },
        "unsafe": {
            "english":  "That query is not allowed.",
            "hindi":    "यह क्वेरी अनुमत नहीं है।",
            "hinglish": "Yeh query allowed nahi hai.",
            "german":   "Diese Abfrage ist nicht erlaubt.",
        },
        "cant_answer": {
            "english":  "I couldn't build a query for that. Try rephrasing — for example, mention a company (SMP, SMRC), a region (Germany, China), or a fiscal year (FY 2025/26).",
            "hindi":    "मैं इसके लिए क्वेरी नहीं बना सका। कंपनी, क्षेत्र या वर्ष के साथ दोबारा पूछें।",
            "hinglish": "Iska query nahi bana paaya. Company, region ya year ke saath dobara pucho.",
            "german":   "Konnte keine Abfrage erstellen. Versuchen Sie es mit Unternehmen, Region oder Jahr.",
        },
        "internal_error": {
            "english":  "An internal error occurred. Please try again.",
            "hindi":    "आंतरिक त्रुटि हुई। पुनः प्रयास करें।",
            "hinglish": "Kuch error aa gayi. Dobara try karo.",
            "german":   "Interner Fehler. Bitte erneut versuchen.",
        },
    }
    t = templates.get(key, {}).get(lang) or templates.get(key, {}).get("english", key)
    for k, v in kwargs.items():
        t = t.replace("{" + k + "}", str(v))
    return t


# ── OUT-OF-SCOPE ───────────────────────────────────────────

OOS_PATTERNS = [
    r'\bwhat are you\b', r'\bwho are you\b', r'\btum kaun ho\b',
    r'\bwas bist du\b',  r'\bwer bist du\b',
    r'\bhow are you\b',  r'\bkaise ho\b',
    r'\bjoke\b',         r'\bweather\b',    r'\bwetter\b',
    r'\brecipe\b',       r'\bcook\b',       r'\bkhana\b',
    r'\bstock price\b',  r'\bnews\b',       r'\bpoem\b',
    r'\btranslate\b',    r'\bwrite (a|an) (story|essay|letter)\b',
]
def is_oos(q: str) -> bool:
    return any(re.search(p, q) for p in OOS_PATTERNS)


# ── SAFE SQL ───────────────────────────────────────────────

BLOCKED_KW = {
    "DROP", "DELETE", "UPDATE", "INSERT", "ALTER", "TRUNCATE",
    "EXEC", "EXECUTE", "GRANT", "REVOKE", "CREATE", "COPY",
    "CALL", "DO", "SET", "RESET", "VACUUM", "ANALYZE",
}

def is_safe(sql: str) -> bool:
    """Allow one SELECT statement only; PostgreSQL read-only mode is an additional guard."""
    if not isinstance(sql, str) or not sql.strip():
        return False

    statement = sql.strip()
    if not re.match(r"^SELECT\b", statement, flags=re.IGNORECASE):
        return False

    # Allow one optional trailing semicolon, but never multiple SQL statements.
    without_trailing_semicolon = statement.rstrip()
    if without_trailing_semicolon.endswith(";"):
        without_trailing_semicolon = without_trailing_semicolon[:-1]
    if ";" in without_trailing_semicolon:
        return False

    blocked_pattern = r"\b(?:" + "|".join(sorted(BLOCKED_KW)) + r")\b"
    return re.search(blocked_pattern, without_trailing_semicolon, flags=re.IGNORECASE) is None

def sanitise(sql: str) -> str:
    if not sql: return sql
    sql = re.sub(r'\binvestments_budget\b', "investment_budget", sql, flags=re.I)
    sql = re.sub(
        r'\bFROM\s+(customers|projects|budget)\b',
        lambda m: "FROM investment_budget" if m.group(1)=="budget" else "FROM investments",
        sql, flags=re.I
    )
    # Never silently truncate a generated multi-statement response.
    body = sql.rstrip()
    if body.endswith(";"):
        body = body[:-1]
    if ";" in body:
        return sql
    return sql


# ── LLM SCHEMA PROMPT (corrected: row_id is PK) ────────────

SCHEMA = """
You are an expert SQL writer for the Motherson Investment Intelligence PostgreSQL database.
The user may ask in English, Hindi, Hinglish, or German.
If the question is in German or Hindi, translate mentally, then write SQL.
Always return ONLY raw SQL — no explanation, no markdown, no commentary.

=== EXACT SCHEMA (never invent columns or tables) ===

TABLE investments  (row count depends on the loaded dataset)
  row_id          SERIAL PRIMARY KEY
  investment_id   INTEGER  -- per-plant counter, NOT unique across plants
  company         TEXT     -- values: 'SMP', 'SMRC', 'MDRSC', 'Other', 'Unknown'
  region          TEXT     -- values: 'Germany & EE', 'China', 'LATAM', 'Iberica',
                           --         'France & North Africa', 'Mexico', 'USA', 'Unknown'
  plant           TEXT     -- e.g. 'CEFA Poland', 'SMRC Nitra', 'SMP Serbia'
  investment_description  TEXT
  investment_category     TEXT  -- values: 'Customer projects new',
                                --   'Customer projects repeat', 'Expansion',
                                --   'Rationalization', 'Replacement',
                                --   'Environment, Health & Safety (EHS)',
                                --   'Others', 'Unknown'
  customer        TEXT     -- e.g. 'BMW', 'Daimler', 'Volkswagen', 'Unknown'
  car_model       TEXT
  source_of_funding TEXT   -- values: 'Own', 'Leasing', 'Borrowings', 'Customer', 'Other', 'Unknown'
  tangible_intangible TEXT -- values: 'Tangible', 'Intangible', 'Unknown'
  productive_non_productive TEXT -- values: 'Productive', 'Non Productive', 'Unknown'
  mpp_value_level TEXT     -- values: '>=1m', '>=500k & <1m', '>=200k & <500k', '<200k', 'Unknown', 'No L1-L3 Given'
  local_currency  TEXT

TABLE investment_budget  (one row per investment; linked by row_id)
  row_id          INTEGER  (UNIQUE, FK → investments.row_id)
  -- Annual budgets in k EUR (thousands of euros):
  budget_fy_2526  NUMERIC  -- FY 2025/26 = "this year" / "aktuelles Jahr" / "is saal"
  budget_fy_2627  NUMERIC  -- FY 2026/27 = "next year"  / "nächstes Jahr"  / "agla saal"
  plan_fy_2728    NUMERIC  -- FY 2027/28
  plan_fy_2829    NUMERIC  -- FY 2028/29
  plan_fy_2930    NUMERIC  -- FY 2029/30
  total_5y_k_eur  NUMERIC  -- pre-calculated 5-year total

TABLE investment_monthly_cashflow
  row_id          INTEGER  (FK → investments.row_id)
  period_date     DATE     -- e.g. '2025-04-01'
  fiscal_year     TEXT     -- '2025/26' or '2026/27'
  amount_k_eur    NUMERIC

=== STRICT RULES ===
1. All budget values are in k EUR (thousands). SUM(budget_fy_2526) = total in k EUR.
2. Always JOIN on row_id: investments i JOIN investment_budget b ON i.row_id = b.row_id
3. NEVER join on investment_id — it is NOT unique (it repeats across plants).
4. COUNT(*) for counting investments — never SUM for a count.
5. Use ILIKE for text search: i.investment_description ILIKE '%cooling%'
6. For descriptions, search BOTH English and German terms where applicable
   (e.g. "cooling" → also 'kühlung' or 'kuehlung').
7. Only SELECT statements — never INSERT/UPDATE/DELETE/DROP/ALTER/CREATE.
8. Return ONLY the raw SQL query — no explanation, no markdown fences.
9. No "actual spend", "realized", "disbursed" column exists — do not invent one.
10. No "status", "approved", "started", "completed" column exists — do not invent one.
11. If you cannot write a valid query, return exactly: SELECT 'unsupported' AS error

=== FEW-SHOT EXAMPLES ===

Q: What is the total budget for SMP in FY 2025/26?
SQL: SELECT SUM(b.budget_fy_2526) AS total_k_eur FROM investments i JOIN investment_budget b ON i.row_id = b.row_id WHERE i.company = 'SMP'

Q: How many investments are there in China?
SQL: SELECT COUNT(*) AS investment_count FROM investments WHERE region = 'China'

Q: Show top 5 plants by budget this year
SQL: SELECT i.plant, SUM(b.budget_fy_2526) AS budget_k_eur FROM investments i JOIN investment_budget b ON i.row_id = b.row_id GROUP BY i.plant ORDER BY budget_k_eur DESC LIMIT 5

Q: List investments with the word pump
SQL: SELECT i.company, i.region, i.plant, i.investment_description, b.total_5y_k_eur FROM investments i JOIN investment_budget b ON i.row_id = b.row_id WHERE i.investment_description ILIKE '%pump%' ORDER BY b.total_5y_k_eur DESC NULLS LAST

Q: Show investments containing cooling
SQL: SELECT i.company, i.region, i.plant, i.investment_description, b.total_5y_k_eur FROM investments i JOIN investment_budget b ON i.row_id = b.row_id WHERE i.investment_description ILIKE '%cooling%' OR i.investment_description ILIKE '%kühlung%' OR i.investment_description ILIKE '%kuehlung%' ORDER BY b.total_5y_k_eur DESC NULLS LAST

Q: Wie hoch ist das Gesamtbudget für die Region Deutschland?
SQL: SELECT SUM(b.budget_fy_2526) AS total_k_eur FROM investments i JOIN investment_budget b ON i.row_id = b.row_id WHERE i.region = 'Germany & EE'

Q: SMP ka total 5 saal ka budget kitna hai?
SQL: SELECT SUM(b.budget_fy_2526 + b.budget_fy_2627 + b.plan_fy_2728 + b.plan_fy_2829 + b.plan_fy_2930) AS total_5y_k_eur FROM investments i JOIN investment_budget b ON i.row_id = b.row_id WHERE i.company = 'SMP'

Q: Which investment categories exist and how many projects each?
SQL: SELECT investment_category, COUNT(*) AS project_count FROM investments GROUP BY investment_category ORDER BY project_count DESC
"""


# ── DESCRIPTION SEARCH KEYWORDS (Fix #12) ──────────────────
# Common nouns users ask about that should trigger description search.
# (Deliberately minimal — falls back to Gemini for anything else.)
DESCRIPTION_KEYWORDS = {
    "pump", "pumps", "cooling", "heating", "welding", "robot", "robotics",
    "injection", "molding", "molding machine", "conveyor", "machine",
    "assembly", "painting", "laser", "press", "oven", "furnace",
    "compressor", "turbine", "automation", "forklift", "crane",
    "chiller", "dryer", "mixer", "hydraulic", "pneumatic",
}


# ── INTENT PARSER ──────────────────────────────────────────

def parse_intent(q_norm: str, q_raw: str) -> dict:
    intent = {
        "company":           None,
        "region":            None,
        "region2":           None,
        "customer":          None,
        "category":          None,
        "plant_search":      None,
        "description_term":  None,    # NEW: free-text keyword for description search
        "fy_col":            None,
        "fy_col2":           None,
        "compare":           False,
        "top_n":             None,
        "threshold":         None,
        "zero_budget":       False,
        "intent_type":       "general",
        "requested_chart":   None,
    }

    # Company
    for co in ["smp","smrc","mdrsc"]:
        if re.search(r'\b' + co + r'\b', q_raw, re.I):
            intent["company"] = co.upper()
            break

    # Region
    for kw, rv in REGION_MAP.items():
        if re.search(r'\b' + re.escape(kw) + r'\b', q_raw, re.I):
            intent["region"] = rv
            break

    # Plant-level search
    plant_keywords = [
        "serbia","neustadt","oldenburg","gottingen","kaluga","nitra",
        "cpat","gondecourt","palmela","zitlaltepec","tetouan","boetzingen",
        "shenyang","tianjin","radomierz","neuses","hungary","poland",
    ]
    for pk in plant_keywords:
        if re.search(r'\b' + pk + r'\b', q_raw, re.I):
            intent["plant_search"] = pk
            break

    # Customer
    for name in KNOWN_CUSTOMERS:
        if re.search(r'\b' + re.escape(name) + r'\b', q_raw, re.I):
            intent["customer"] = name
            break

    # Category
    for kw, cv in CATEGORY_MAP.items():
        if kw in q_norm:
            intent["category"] = cv
            break

    # Zero budget detection
    if re.search(r'\b(zero budget|no budget|null budget|zero.{0,10}budget|budget.{0,10}zero)\b', q_norm):
        intent["zero_budget"] = True

    # Description keyword search (Fix #6)
    # Strategy: prefer matching a known DESCRIPTION_KEYWORDS term anywhere in the
    # query first (e.g. "pump", "cooling"). Fall back to extracting a noun that
    # follows an explicit marker ("word X", "containing X").
    _DESC_STOPWORDS = {
        "the","a","an","total","budget","high","low","many","much",
        "description","descriptions","word","words","keyword","keywords",
        "term","terms","name","names","text","field","fields",
        "investment","investments","project","projects",
    }
    for kw in DESCRIPTION_KEYWORDS:
        if re.search(r'\b' + re.escape(kw) + r'\b', q_norm):
            intent["description_term"] = kw
            break
    if not intent["description_term"]:
        # "word X", "containing X", "contains X", "with X" — but skip stopwords,
        # and keep scanning if the first capture is a stopword.
        for m in re.finditer(r'\b(?:word|containing|contains|with)\s+(\w+)\b', q_norm):
            term = m.group(1)
            if term not in _DESC_STOPWORDS and len(term) >= 3:
                intent["description_term"] = term
                break

    # Fiscal year — scan FY_COL_MAP tokens
    for token, col in FY_COL_MAP.items():
        if token in q_norm:
            intent["fy_col"] = col
            break
    # Raw scan for slash formats
    if re.search(r'2025/26|fy\s*2025\b', q_raw, re.I):
        intent["fy_col"] = "budget_fy_2526"
    elif re.search(r'2026/27|fy\s*2026\b', q_raw, re.I):
        intent["fy_col"] = "budget_fy_2627"
    elif re.search(r'2027/28|fy\s*2027\b', q_raw, re.I):
        intent["fy_col"] = "plan_fy_2728"
    elif re.search(r'2028/29|fy\s*2028\b', q_raw, re.I):
        intent["fy_col"] = "plan_fy_2829"
    elif re.search(r'2029/30|fy\s*2029\b', q_raw, re.I):
        intent["fy_col"] = "plan_fy_2930"

    # Year range detection (Fix #2) — overrides single-FY detection
    if detect_year_range(q_raw):
        intent["fy_col"] = "total_5y_k_eur"

    # Explicit chart type
    if re.search(r'\bbar chart\b', q_norm):    intent["requested_chart"] = "bar"
    elif re.search(r'\bpie chart\b', q_norm):  intent["requested_chart"] = "pie"
    elif re.search(r'\bline chart\b', q_norm): intent["requested_chart"] = "line"

    # Comparison
    if re.search(r'\b(vs|versus|compare|between|against|vergleich|zwischen)\b', q_norm):
        intent["compare"] = True
        fy_found = []
        for token, col in FY_COL_MAP.items():
            if token in q_norm and col not in fy_found:
                fy_found.append(col)
        for pat, col in [
            (r'2025/26', "budget_fy_2526"),
            (r'2026/27', "budget_fy_2627"),
            (r'2027/28', "plan_fy_2728"),
        ]:
            if re.search(pat, q_raw) and col not in fy_found:
                fy_found.append(col)
        if len(fy_found) >= 2:
            intent["fy_col"]  = fy_found[0]
            intent["fy_col2"] = fy_found[1]

        # Detect second region for region vs region comparison
        if intent["region"]:
            regions_found = []
            for key, val in REGION_MAP.items():
                if key in q_raw.lower():
                    if val not in regions_found:
                        regions_found.append(val)
            if len(regions_found) >= 2:
                intent["region"]  = regions_found[0]
                intent["region2"] = regions_found[1]

    # Top-N
    top_m = re.search(r'\btop\s+(\d+)\b', q_norm)
    if top_m:
        intent["top_n"] = int(top_m.group(1))

    # Threshold
    thresh_m = re.search(
        r'(?:above|over|more than|greater than|>)\s*([\d,.]+)\s*(m|million|k|thousand|b|billion)?',
        q_norm
    )
    if thresh_m:
        val = float(thresh_m.group(1).replace(",",""))
        unit = (thresh_m.group(2) or "").lower()
        if unit in ("m","million"):   val *= 1000
        elif unit in ("b","billion"): val *= 1_000_000
        intent["threshold"] = val

    # ── Intent type ────────────────────────────────────────
    # Cross-dimensional categorical analysis is structural, not fiscal-year-specific.
    if (
        intent["category"]
        and re.search(r"\b(funding|source of funding|funding source|financing)\b", q_norm)
        and re.search(r"\b(unknown|missing|unspecified|not specified|breakdown|distribution|why|reason|high|higher)\b", q_norm)
    ):
        intent["intent_type"] = "funding_distribution"
    elif (
        re.search(r"\b(category|categor(?:y|ies)|investment categor)\b", q_norm)
        and re.search(r"\b(funding|source of funding|funding source)\b", q_norm)
        and re.search(r"\b(relationship|relate|related|relates|between|pattern|cross.?tab|breakdown|association|correlation|analyse|analyze)\b", q_norm)
    ):
        intent["intent_type"] = "category_funding_relationship"
    # Description search takes priority for actual asset / description terms.
    elif intent["description_term"]:
        intent["intent_type"] = "description_search"
    elif re.search(r'\b(?:by fiscal year|fiscal year wise|fiscal-year-wise|by financial year)\b', q_norm):
        intent["intent_type"] = "by_fiscal_year"
    elif re.search(r'\b(capex)\b', q_norm):
        intent["intent_type"] = "capex"
    elif intent["zero_budget"]:
        intent["intent_type"] = "zero_budget"
    elif intent["compare"]:
        intent["intent_type"] = "compare"
    elif intent["top_n"] and re.search(r'\bregions?\b', q_norm) and re.search(r'\b(investments?|projects?|records?)\b', q_norm):
        # Ranking regions by investment volume is a structural count query,
        # not a fiscal-year budget query.
        intent["intent_type"] = "by_region_count"
    elif intent["top_n"]:
        intent["intent_type"] = "top_n"
    elif intent["threshold"]:
        intent["intent_type"] = "threshold"
    elif re.search(r'\b(per company|how many.{0,20}compan|count.{0,20}compan|compan.{0,20}count)\b', q_norm):
        intent["intent_type"] = "by_company_count"
    elif re.search(r'\b(per region|how many.{0,20}region|count.{0,20}region)\b', q_norm):
        intent["intent_type"] = "by_region_count"
    elif re.search(r'\b(budget.{0,20}compan|compan.{0,20}budget|by company|company.wise|total.{0,10}compan)\b', q_norm) or \
         (not intent["company"] and re.search(r'\bcompan\b', q_norm) and re.search(r'\b(budget|total|spend)\b', q_norm)):
        intent["intent_type"] = "by_company_budget"
    elif re.search(r'\b(budget.{0,20}region|region.{0,20}budget|by region|region.wise)\b', q_norm) or \
         (not intent["region"] and re.search(r'\bregion\b', q_norm) and re.search(r'\b(budget|total|spend)\b', q_norm)):
        intent["intent_type"] = "by_region_budget"
    elif re.search(r'\b(by plant|plant.wise|top plant|highest.{0,20}plant|plant.{0,20}highest|which plant)\b', q_norm):
        intent["intent_type"] = "by_plant"
    elif re.search(r'\b(by category|categor|investment categor)\b', q_norm) or \
         (intent["requested_chart"] == "pie" and re.search(r'categor', q_norm)):
        intent["intent_type"] = "by_category"
    elif re.search(r'\b(by customer|customer.wise|top customer)\b', q_norm):
        intent["intent_type"] = "by_customer_budget"
    elif re.search(r'\b(monthly|cashflow|month.wise)\b', q_norm):
        intent["intent_type"] = "cashflow"
    elif re.search(r'\b(tangible|intangible)\b', q_norm):
        intent["intent_type"] = "tangible_split"
    elif re.search(r'\bavg\b', q_norm):
        intent["intent_type"] = "average"
    # Structural counts
    elif re.search(r'\b(how many|count|kitne|anzahl|ginti)\b', q_norm) and \
         not re.search(r'\b(budget|eur|spend)\b', q_norm):
        if re.search(r'\bplant', q_norm):
            intent["intent_type"] = "count_plants"
        elif re.search(r'\bregion', q_norm) and not intent["company"] and not intent["region"]:
            intent["intent_type"] = "count_regions"
        elif re.search(r'\bcompan', q_norm) and not intent["company"]:
            intent["intent_type"] = "by_company_count"
        else:
            intent["intent_type"] = "count_total"
    # List detail — only when a filter is present
    elif re.search(r'\b(show|list|display|give me)\b', q_norm) and \
         re.search(r'\b(all\s+)?(investments?|projects?)\b', q_norm) and \
         (intent["region"] or intent["company"] or intent["customer"] or intent["category"] or intent["plant_search"]):
        intent["intent_type"] = "list_detail"

    return intent


# ── NEEDS YEAR? (Fix #5: removed "general" from financial set) ─

def needs_year(intent: dict) -> bool:
    """
    Returns True ONLY for intents that are explicitly FINANCIAL and
    have no fiscal year yet. "general" is no longer forced to ask for a year —
    build_sql either handles it or we fall through to LLM.
    """
    itype = intent["intent_type"]
    if intent["fy_col"] is not None:
        return False
    if itype in STRUCTURAL_INTENTS:
        return False
    financial = {
        "by_company_budget", "by_region_budget", "by_plant", "by_customer_budget",
        "top_n", "threshold", "zero_budget", "compare", "capex",
    }
    return itype in financial


# ── SQL BUILDER ────────────────────────────────────────────

# Whitelist of allowed fiscal-year column names (safe to interpolate as identifiers)
_ALLOWED_FY_COLS = {
    "budget_fy_2526", "budget_fy_2627", "plan_fy_2728",
    "plan_fy_2829",   "plan_fy_2930",   "total_5y_k_eur",
}

def build_sql(intent: dict, q_norm: str, q_raw: str):
    """
    Returns (sql_string, params_dict) or None.
    All user-supplied filter values use SQLAlchemy bound parameters (:name)
    so they are never interpolated into the query string.
    """
    raw_fc  = intent["fy_col"] or "budget_fy_2526"
    raw_fc2 = intent["fy_col2"]
    fc  = raw_fc  if raw_fc  in _ALLOWED_FY_COLS else "budget_fy_2526"
    fc2 = raw_fc2 if raw_fc2 in _ALLOWED_FY_COLS else None

    co    = intent["company"]
    reg   = intent["region"]
    cust  = intent["customer"]
    cat   = intent["category"]
    ps    = intent.get("plant_search")
    dt    = intent.get("description_term")
    n     = intent["top_n"]
    thr   = intent["threshold"]
    itype = intent["intent_type"]

    def where(extras=None, include_category=True):
        conds  = []
        params = {}
        if co:
            conds.append("i.company = :company")
            params["company"] = co
        if reg:
            conds.append("i.region = :region")
            params["region"] = reg
        if ps:
            conds.append("LOWER(i.plant) ILIKE :plant_search")
            params["plant_search"] = f"%{ps.lower()}%"
        if cust:
            conds.append("LOWER(i.customer) LIKE :customer")
            params["customer"] = f"%{cust.lower()}%"
        if cat and include_category:
            conds.append("i.investment_category = :category")
            params["category"] = cat
        if dt:
            conds.append("LOWER(i.investment_description) LIKE :desc_term")
            params["desc_term"] = f"%{dt.lower()}%"
        if extras:
            conds.extend(extras)
        clause = ("WHERE " + " AND ".join(conds)) if conds else ""
        return clause, params

    join = "FROM investments i JOIN investment_budget b ON i.row_id = b.row_id"
    lim  = f"LIMIT {n}" if n else ""

    # Description search (Fix #6)
    if itype == "description_search":
        w, p = where()
        # Use fc column or 5y total depending on what user asked
        budget_expr = f"b.{fc}" if fc != "total_5y_k_eur" else "b.total_5y_k_eur"
        return f"""
            SELECT i.company, i.region, i.plant,
                   i.investment_description, i.customer,
                   {budget_expr} AS budget_k_eur, b.total_5y_k_eur
            {join} {w}
            ORDER BY b.total_5y_k_eur DESC NULLS LAST LIMIT 100
        """, p

    # Zero budget
    if itype == "zero_budget":
        w, p = where([f"b.{fc} = 0"])
        return f"""
            SELECT i.investment_id, i.company, i.region, i.plant,
                   i.investment_category, i.customer, b.{fc} AS budget_k_eur
            {join} {w}
            ORDER BY i.company, i.region LIMIT 100
        """, p

    # Capex
    if itype == "capex":
        w, p = where(["i.tangible_intangible = 'Tangible'",
                      "i.productive_non_productive = 'Productive'"])
        return f"""
            SELECT i.company, i.region, i.investment_category,
                   COUNT(*) AS project_count, SUM(b.{fc}) AS budget_k_eur
            {join} {w}
            GROUP BY i.company, i.region, i.investment_category
            ORDER BY budget_k_eur DESC {lim or 'LIMIT 50'}
        """, p

    # Structural: distinct entity counts
    if itype == "count_plants":
        return "SELECT COUNT(DISTINCT plant) AS plant_count FROM investments", {}

    if itype == "count_regions":
        return "SELECT COUNT(DISTINCT region) AS region_count FROM investments", {}

    # Structural: total count
    if itype == "count_total":
        if co or reg or cust or cat or ps:
            w, p = where()
            return f"SELECT COUNT(*) AS investment_count FROM investments i {w}", p
        return "SELECT COUNT(*) AS total_investments FROM investments", {}

    # Structural: count by company
    if itype == "by_company_count":
        return "SELECT company, COUNT(*) AS investment_count FROM investments GROUP BY company ORDER BY investment_count DESC", {}

    # Structural: count by region
    if itype == "by_region_count":
        sql = "SELECT region, COUNT(*) AS investment_count FROM investments GROUP BY region ORDER BY investment_count DESC"
        if n:
            sql += f" LIMIT {int(n)}"
        return sql, {}

    # Fiscal-year breakdown: return one total for each year, preserving
    # any company / region / plant / customer / category filters in the question.
    if itype == "by_fiscal_year":
        year_columns = [
            ("FY 2025/26", "budget_fy_2526"),
            ("FY 2026/27", "budget_fy_2627"),
            ("FY 2027/28", "plan_fy_2728"),
            ("FY 2028/29", "plan_fy_2829"),
            ("FY 2029/30", "plan_fy_2930"),
        ]
        w, p = where()
        parts = [
            f"SELECT {sort_order} AS sort_order, '{label}' AS fiscal_year, "
            f"SUM(COALESCE(b.{column}, 0)) AS total_budget_k_eur "
            f"{join} {w}"
            for sort_order, (label, column) in enumerate(year_columns, start=1)
        ]
        sql = (
            "SELECT fiscal_year, total_budget_k_eur FROM ("
            + " UNION ALL ".join(parts)
            + ") AS fiscal_year_totals ORDER BY sort_order"
        )
        return sql, p

    # Average
    if itype == "average":
        if re.search(r'region', q_norm):
            return f"""
                SELECT i.region,
                       ROUND(AVG(b.{fc})::numeric, 2) AS avg_budget_k_eur,
                       COUNT(*) AS project_count
                {join} GROUP BY i.region ORDER BY avg_budget_k_eur DESC
            """, {}
        if re.search(r'compan', q_norm):
            return f"""
                SELECT i.company,
                       ROUND(AVG(b.{fc})::numeric, 2) AS avg_budget_k_eur,
                       COUNT(*) AS project_count
                {join} GROUP BY i.company ORDER BY avg_budget_k_eur DESC
            """, {}
        return f"SELECT ROUND(AVG({fc})::numeric, 2) AS avg_budget_k_eur FROM investment_budget", {}

    # List detail
    if itype == "list_detail":
        w, p = where()
        return f"""
            SELECT i.investment_id, i.company, i.region, i.plant,
                   i.investment_category, i.customer,
                   b.{fc} AS budget_k_eur, b.total_5y_k_eur
            {join} {w}
            ORDER BY b.{fc} DESC NULLS LAST LIMIT 50
        """, p

    # Compare: region vs region
    reg2 = intent.get("region2")
    if itype == "compare" and reg and reg2:
        return f"""
            SELECT :reg1 AS region, SUM(b.{fc}) AS budget_k_eur, COUNT(*) AS project_count
            FROM investments i JOIN investment_budget b ON i.row_id = b.row_id
            WHERE i.region = :reg1
            UNION ALL
            SELECT :reg2, SUM(b.{fc}), COUNT(*)
            FROM investments i JOIN investment_budget b ON i.row_id = b.row_id
            WHERE i.region = :reg2
        """, {"reg1": reg, "reg2": reg2}

    # Compare: FY vs FY
    if itype == "compare" and fc2:
        w, p = where()
        return f"""
            SELECT '{fc}' AS fiscal_year, SUM(b.{fc}) AS budget_k_eur
            FROM investments i JOIN investment_budget b ON i.row_id = b.row_id {w}
            UNION ALL
            SELECT '{fc2}', SUM(b.{fc2})
            FROM investments i JOIN investment_budget b ON i.row_id = b.row_id {w}
        """, p

    # Compare: two customers
    if itype == "compare" and cust:
        first, second = cust, None
        for name in KNOWN_CUSTOMERS:
            if name != first and re.search(r'\b'+re.escape(name)+r'\b', q_raw, re.I):
                second = name; break
        if second:
            return f"""
                SELECT '{first.upper()}' AS customer,
                    SUM(CASE WHEN LOWER(i.customer) LIKE :cust1 THEN b.{fc} ELSE 0 END) AS budget_k_eur,
                    COUNT(CASE WHEN LOWER(i.customer) LIKE :cust1 THEN 1 END) AS project_count
                FROM investments i JOIN investment_budget b ON i.row_id = b.row_id
                UNION ALL
                SELECT '{second.upper()}',
                    SUM(CASE WHEN LOWER(i.customer) LIKE :cust2 THEN b.{fc} ELSE 0 END),
                    COUNT(CASE WHEN LOWER(i.customer) LIKE :cust2 THEN 1 END)
                FROM investments i JOIN investment_budget b ON i.row_id = b.row_id
            """, {"cust1": f"%{first}%", "cust2": f"%{second}%"}

    # Compare: two companies
    if itype == "compare" and co:
        first_co, second_co = co, None
        for c in ["SMP","SMRC","MDRSC"]:
            if c != first_co and re.search(r'\b'+c+r'\b', q_raw, re.I):
                second_co = c; break
        if second_co:
            return f"""
                SELECT :co1 AS company, SUM(b.{fc}) AS budget_k_eur, COUNT(*) AS project_count
                FROM investments i JOIN investment_budget b ON i.row_id = b.row_id
                WHERE i.company = :co1
                UNION ALL
                SELECT :co2, SUM(b.{fc}), COUNT(*)
                FROM investments i JOIN investment_budget b ON i.row_id = b.row_id
                WHERE i.company = :co2
            """, {"co1": first_co, "co2": second_co}

    # Threshold
    if itype == "threshold" and thr is not None:
        w, p = where([f"b.{fc} > {float(thr)}"])
        return f"""
            SELECT i.company, i.region, i.plant, i.investment_category,
                   i.investment_description, b.{fc} AS budget_k_eur
            {join} {w} ORDER BY b.{fc} DESC {lim or 'LIMIT 50'}
        """, p

    # By plant
    if itype == "by_plant":
        w, p = where()
        return f"""
            SELECT i.plant, i.company, i.region,
                   SUM(b.{fc}) AS budget_k_eur, COUNT(*) AS project_count
            {join} {w}
            GROUP BY i.plant, i.company, i.region
            ORDER BY budget_k_eur DESC {lim or 'LIMIT 10'}
        """, p

    # Top-N
    if itype == "top_n":
        w, p = where()
        if re.search(r'\bcustomer', q_norm):
            extra = "AND i.customer IS NOT NULL AND i.customer != 'Unknown'"
            clause = f"{w} {extra}" if w else f"WHERE i.customer IS NOT NULL AND i.customer != 'Unknown'"
            return f"""
                SELECT i.customer, SUM(b.{fc}) AS budget_k_eur, COUNT(*) AS project_count
                {join} {clause}
                GROUP BY i.customer ORDER BY budget_k_eur DESC {lim or 'LIMIT 10'}
            """, p
        if re.search(r'\bcompan', q_norm):
            return f"""
                SELECT i.company, SUM(b.{fc}) AS budget_k_eur, COUNT(*) AS project_count
                {join} {w} GROUP BY i.company ORDER BY budget_k_eur DESC {lim or 'LIMIT 10'}
            """, p
        if re.search(r'\bregion', q_norm):
            return f"""
                SELECT i.region, SUM(b.{fc}) AS budget_k_eur, COUNT(*) AS project_count
                {join} {w} GROUP BY i.region ORDER BY budget_k_eur DESC {lim or 'LIMIT 10'}
            """, p
        if re.search(r'\bplant', q_norm):
            return f"""
                SELECT i.plant, SUM(b.{fc}) AS budget_k_eur, COUNT(*) AS project_count
                {join} {w} GROUP BY i.plant ORDER BY budget_k_eur DESC {lim or 'LIMIT 10'}
            """, p
        return f"""
            SELECT i.plant, i.company, i.region, i.investment_category,
                   b.{fc} AS budget_k_eur, b.total_5y_k_eur
            {join} {w} ORDER BY b.{fc} DESC {lim or 'LIMIT 10'}
        """, p

    # Category-specific missing-funding investigation. Keep all categories in the
    # result so the requested category can be compared with the rest of the dataset.
    if itype == "funding_distribution":
        w, p = where(include_category=False)
        return f"""
            SELECT
                i.investment_category,
                i.source_of_funding,
                COUNT(*) AS investment_count,
                ROUND(100.0 * COUNT(*) /
                    NULLIF(SUM(COUNT(*)) OVER (PARTITION BY i.investment_category), 0), 2
                ) AS category_pct,
                ROUND(100.0 * COUNT(*) /
                    NULLIF(SUM(COUNT(*)) OVER (PARTITION BY i.source_of_funding), 0), 2
                ) AS funding_pct
            FROM investments i
            {w}
            GROUP BY i.investment_category, i.source_of_funding
            ORDER BY i.investment_category, investment_count DESC
        """, p

    # Category × funding-source relationship: all loaded records, no fiscal-year filter.
    if itype == "category_funding_relationship":
        w, p = where()
        return f"""
            SELECT
                i.investment_category,
                i.source_of_funding,
                COUNT(*) AS investment_count,
                ROUND(100.0 * COUNT(*) /
                    NULLIF(SUM(COUNT(*)) OVER (PARTITION BY i.investment_category), 0), 2
                ) AS category_pct,
                ROUND(100.0 * COUNT(*) /
                    NULLIF(SUM(COUNT(*)) OVER (PARTITION BY i.source_of_funding), 0), 2
                ) AS funding_pct,
                ROUND(100.0 * COUNT(*) /
                    NULLIF(SUM(COUNT(*)) OVER (), 0), 2
                ) AS overall_pct
            FROM investments i
            {w}
            GROUP BY i.investment_category, i.source_of_funding
            ORDER BY i.investment_category, investment_count DESC
        """, p

    # By category
    if itype == "by_category" or (cat and not co and not reg and not cust):
        w, p = where()
        return f"""
            SELECT i.investment_category, COUNT(*) AS count, SUM(b.{fc}) AS budget_k_eur
            {join} {w} GROUP BY i.investment_category ORDER BY budget_k_eur DESC
        """, p

    # By company (budget)
    if itype == "by_company_budget":
        w, p = where()
        return f"""
            SELECT i.company, SUM(b.{fc}) AS budget_k_eur, COUNT(*) AS project_count
            {join} {w} GROUP BY i.company ORDER BY budget_k_eur DESC
        """, p

    # By region (budget)
    if itype == "by_region_budget":
        w, p = where()
        return f"""
            SELECT i.region, SUM(b.{fc}) AS budget_k_eur, COUNT(*) AS project_count
            {join} {w} GROUP BY i.region ORDER BY budget_k_eur DESC
        """, p

    # By customer (budget)
    if itype == "by_customer_budget":
        w, p = where(["i.customer IS NOT NULL", "i.customer != 'Unknown'"])
        return f"""
            SELECT i.customer, SUM(b.{fc}) AS budget_k_eur, COUNT(*) AS project_count
            {join} {w} GROUP BY i.customer ORDER BY budget_k_eur DESC {lim or 'LIMIT 10'}
        """, p

    # Plant-level query (e.g. "SMP Serbia")
    if ps:
        w, p = where()
        return f"""
            SELECT i.plant, i.company, i.region, COUNT(*) AS project_count,
                   SUM(b.{fc}) AS budget_k_eur, SUM(b.total_5y_k_eur) AS total_5y_k_eur
            {join} {w}
            GROUP BY i.plant, i.company, i.region ORDER BY budget_k_eur DESC
        """, p

    # Specific company + region
    if co and reg:
        return f"""
            SELECT i.company, i.region, COUNT(*) AS project_count,
                   SUM(b.{fc}) AS budget_k_eur, SUM(b.total_5y_k_eur) AS total_5y_k_eur
            {join} WHERE i.company = :company AND i.region = :region
            GROUP BY i.company, i.region
        """, {"company": co, "region": reg}

    # Specific company (Fix #7: single-escape \b, was \b)
    if co:
        if cat:
            return f"""
                SELECT i.company, i.investment_category, COUNT(*) AS project_count,
                       SUM(b.{fc}) AS budget_k_eur, SUM(b.total_5y_k_eur) AS total_5y_k_eur
                FROM investments i JOIN investment_budget b ON i.row_id = b.row_id
                WHERE i.company = :company AND i.investment_category = :category
                GROUP BY i.company, i.investment_category ORDER BY budget_k_eur DESC
            """, {"company": co, "category": cat}
        # If asking for a single total (not breakdown), return one row
        if re.search(r'\b(total|sum|gesamt|kul|overall|how much|kitna|budget)\b', q_norm):
            return f"""
                SELECT i.company,
                       SUM(b.{fc}) AS budget_k_eur,
                       COUNT(*) AS project_count,
                       SUM(b.total_5y_k_eur) AS total_5y_k_eur
                {join} WHERE i.company = :company
                GROUP BY i.company
            """, {"company": co}
        return f"""
            SELECT i.company, i.investment_category, COUNT(*) AS project_count,
                   SUM(b.{fc}) AS budget_k_eur, SUM(b.total_5y_k_eur) AS total_5y_k_eur
            {join} WHERE i.company = :company
            GROUP BY i.company, i.investment_category ORDER BY budget_k_eur DESC
        """, {"company": co}

    # Specific region
    if reg:
        if cat:
            return f"""
                SELECT i.region, i.investment_category, COUNT(*) AS project_count,
                       SUM(b.{fc}) AS budget_k_eur
                FROM investments i JOIN investment_budget b ON i.row_id = b.row_id
                WHERE i.region = :region AND i.investment_category = :category
                GROUP BY i.region, i.investment_category ORDER BY budget_k_eur DESC
            """, {"region": reg, "category": cat}
        return f"""
            SELECT i.region, i.company, COUNT(*) AS project_count,
                   SUM(b.{fc}) AS budget_k_eur, SUM(b.total_5y_k_eur) AS total_5y_k_eur
            {join} WHERE i.region = :region
            GROUP BY i.region, i.company ORDER BY budget_k_eur DESC
        """, {"region": reg}

    # Specific customer
    if cust:
        return f"""
            SELECT i.company, i.region, COUNT(*) AS project_count, SUM(b.{fc}) AS budget_k_eur
            {join} WHERE LOWER(i.customer) LIKE :customer
            GROUP BY i.company, i.region ORDER BY budget_k_eur DESC
        """, {"customer": f"%{cust.lower()}%"}

    # Cashflow
    if itype == "cashflow" or re.search(r'\b(monthly|cashflow|month.wise)\b', q_norm):
        if re.search(r'2025/26|2526|this year|current', q_norm):
            return """
                SELECT period_date, SUM(amount_k_eur) AS amount_k_eur
                FROM investment_monthly_cashflow WHERE fiscal_year = :fy
                GROUP BY period_date ORDER BY period_date
            """, {"fy": "2025/26"}
        if re.search(r'2026/27|2627|next year', q_norm):
            return """
                SELECT period_date, SUM(amount_k_eur) AS amount_k_eur
                FROM investment_monthly_cashflow WHERE fiscal_year = :fy
                GROUP BY period_date ORDER BY period_date
            """, {"fy": "2026/27"}
        return """
            SELECT period_date, SUM(amount_k_eur) AS amount_k_eur
            FROM investment_monthly_cashflow
            GROUP BY period_date ORDER BY period_date
        """, {}

    # 5-year total
    if fc == "total_5y_k_eur":
        return TRUE_5Y_SQL, {}

    # Tangible/intangible
    if re.search(r'\b(tangible|intangible)\b', q_norm):
        return f"""
            SELECT i.tangible_intangible, COUNT(*) AS count, SUM(b.{fc}) AS budget_k_eur
            {join} GROUP BY i.tangible_intangible ORDER BY budget_k_eur DESC
        """, {}

    # Funding source
    if re.search(r'\b(funding|source|leasing|borrowing)\b', q_norm):
        return f"""
            SELECT i.source_of_funding, COUNT(*) AS count, SUM(b.{fc}) AS budget_k_eur
            {join} GROUP BY i.source_of_funding ORDER BY budget_k_eur DESC
        """, {}

    # Simple total budget (only when explicit)
    if re.search(r'\b(total|sum|gesamt|kul|overall|budget)\b', q_norm):
        return f"SELECT SUM({fc}) AS total_k_eur FROM investment_budget", {}

    # Generic count
    if re.search(r'\b(how many|count|kitne)\b', q_norm):
        return "SELECT COUNT(*) AS total_investments FROM investments", {}

    # No rule matched — let LLM try
    return None


# ── GENERATE INSIGHT (fully multilingual) ──────────────────

def generate_insight(
    df: pd.DataFrame, intent: dict, q_norm: str, lang: str,
    currency_fmt: str = "us",
) -> str:
    if df is None or df.empty:
        return ""
    try:
        if intent.get("intent_type") == "funding_distribution":
            counts = pd.to_numeric(df["investment_count"], errors="coerce").fillna(0)
            total = int(counts.sum())
            target = str(intent.get("category") or "Unknown")
            category_rows = df[df["investment_category"].astype(str).str.casefold() == target.casefold()]
            if category_rows.empty:
                return f"_No funding records were found for {target}._"

            category_total = int(pd.to_numeric(category_rows["investment_count"], errors="coerce").fillna(0).sum())
            unknown_rows = category_rows[category_rows["source_of_funding"].astype(str).str.casefold() == "unknown"]
            unknown_count = int(pd.to_numeric(unknown_rows["investment_count"], errors="coerce").fillna(0).sum())
            unknown_pct = (unknown_count / category_total * 100) if category_total else 0.0

            all_unknown_rows = df[df["source_of_funding"].astype(str).str.casefold() == "unknown"]
            all_unknown = int(pd.to_numeric(all_unknown_rows["investment_count"], errors="coerce").fillna(0).sum())
            other_total = total - category_total
            other_unknown = all_unknown - unknown_count
            other_unknown_pct = (other_unknown / other_total * 100) if other_total else 0.0

            category_breakdown = category_rows.sort_values("investment_count", ascending=False)
            breakdown = []
            for _, row in category_breakdown.iterrows():
                source = str(row["source_of_funding"])
                count = int(float(row["investment_count"]))
                pct = float(row["category_pct"])
                breakdown.append(f"**{source}**: {format_count(count, currency_fmt)} ({format_decimal(pct, currency_fmt)}%)")

            message = (
                f"In **{target}**, funding is marked **Unknown** for **{format_count(unknown_count, currency_fmt)} "
                f"of {format_count(category_total, currency_fmt)}** records ({format_decimal(unknown_pct, currency_fmt)}%). "
                f"Across the other categories, the Unknown share is {format_decimal(other_unknown_pct, currency_fmt)}% "
                f"({format_count(other_unknown, currency_fmt)} of {format_count(other_total, currency_fmt)} records). "
                f"That is a difference of {format_decimal(unknown_pct - other_unknown_pct, currency_fmt)} percentage points. "
                f"Funding breakdown in {target}: " + "; ".join(breakdown) + ". "
                "The dataset records the funding label but does not contain a reason or explanation field for missing values. "
                "Therefore, it shows that Unknown funding is more common here, but it cannot establish why."
            )
            return message

        if intent.get("intent_type") == "category_funding_relationship":
            total = int(pd.to_numeric(df["investment_count"], errors="coerce").fillna(0).sum())
            category_totals = df.groupby("investment_category")["investment_count"].sum().sort_values(ascending=False)
            funding_totals = df.groupby("source_of_funding")["investment_count"].sum().sort_values(ascending=False)
            if total <= 0:
                return "_No investment records were found for this analysis._"

            top_category = str(category_totals.index[0])
            top_category_count = int(category_totals.iloc[0])
            top_source = str(funding_totals.index[0])
            top_source_count = int(funding_totals.iloc[0])
            own_total = int(funding_totals.get("Own", 0))
            own_share = own_total / total * 100
            top_category_own = df[
                (df["investment_category"].astype(str) == top_category)
                & (df["source_of_funding"].astype(str).str.casefold() == "own")
            ]
            top_category_own_count = int(top_category_own["investment_count"].sum())
            top_category_own_pct = (
                float(top_category_own.iloc[0]["category_pct"]) if not top_category_own.empty else 0.0
            )
            top_category_share = top_category_count / total * 100
            top_source_share = top_source_count / total * 100

            def strongest(source):
                subset = df[df["source_of_funding"].astype(str).str.casefold() == source.casefold()]
                if subset.empty:
                    return ("—", 0, 0, 0)
                row = subset.sort_values("funding_pct", ascending=False).iloc[0]
                return (
                    str(row["investment_category"]),
                    int(row["investment_count"]),
                    int(subset["investment_count"].sum()),
                    float(row["funding_pct"]),
                )

            borrowing_category, borrowing_count, borrowing_total, borrowing_pct = strongest("Borrowings")
            leasing_category, leasing_count, leasing_total, leasing_pct = strongest("Leasing")
            unknown_total = int(funding_totals.get("Unknown", 0))
            unknown_share = unknown_total / total * 100
            unknown_rows = df[
                df["source_of_funding"].astype(str).str.casefold() == "unknown"
            ]
            unknown_rows = unknown_rows[
                unknown_rows["investment_category"].astype(str).str.casefold() != "unknown"
            ].sort_values("category_pct", ascending=False)
            first_missing_category = str(unknown_rows.iloc[0]["investment_category"]) if not unknown_rows.empty else "—"
            first_missing_pct = float(unknown_rows.iloc[0]["category_pct"]) if not unknown_rows.empty else 0.0
            second_missing_category = str(unknown_rows.iloc[1]["investment_category"]) if len(unknown_rows) > 1 else None
            second_missing_pct = float(unknown_rows.iloc[1]["category_pct"]) if len(unknown_rows) > 1 else 0.0

            n = lambda v: format_count(v, currency_fmt)
            p = lambda v: format_decimal(v, currency_fmt)

            if lang == "hindi":
                return (
                    f"सभी उपलब्ध **{n(total)}** निवेश रिकॉर्ड का विश्लेषण: **{top_source}** सबसे आम funding source है "
                    f"— **{n(top_source_count)}** ({p(top_source_share)}%)। **{top_category}** सबसे बड़ी category है "
                    f"— **{n(top_category_count)}** ({p(top_category_share)}%)। कुल रिकॉर्ड में Own funding का share "
                    f"{p(own_share)}% है; **{top_category}** के भीतर यह **{n(top_category_own_count)}** "
                    f"({p(top_category_own_pct)}%) है। Borrowings का सबसे बड़ा हिस्सा **{borrowing_category}** में है "
                    f"({n(borrowing_count)} / {n(borrowing_total)}; {p(borrowing_pct)}%)। Leasing का सबसे बड़ा हिस्सा "
                    f"**{leasing_category}** में है ({n(leasing_count)} / {n(leasing_total)}; {p(leasing_pct)}%)। "
                    f"Funding source **Unknown** है **{n(unknown_total)}** रिकॉर्ड ({p(unknown_share)}%) में। "
                    f"Unknown funding का within-category share सबसे अधिक {first_missing_category} में है ({p(first_missing_pct)}%)"
                    + (f" और {second_missing_category} में {p(second_missing_pct)}%" if second_missing_category else "")
                    + "। यह descriptive association है, causation का प्रमाण नहीं।"
                )
            if lang == "hinglish":
                return (
                    f"All available **{n(total)}** investment records ka analysis: **{top_source}** sabse common funding source hai "
                    f"— **{n(top_source_count)}** ({p(top_source_share)}%). **{top_category}** largest category hai "
                    f"— **{n(top_category_count)}** ({p(top_category_share)}%). Own funding **{n(own_total)}** records "
                    f"({p(own_share)}%) mein hai. Borrowings ka strongest concentration **{borrowing_category}** mein hai "
                    f"({n(borrowing_count)} / {n(borrowing_total)}; {p(borrowing_pct)}%). Leasing ka strongest concentration "
                    f"**{leasing_category}** mein hai ({n(leasing_count)} / {n(leasing_total)}; {p(leasing_pct)}%). "
                    f"Funding source **Unknown** hai **{n(unknown_total)}** records ({p(unknown_share)}%) mein. "
                    f"Unknown funding ka within-category share sabse zyada {first_missing_category} mein hai ({p(first_missing_pct)}%)"
                    + (f" aur {second_missing_category} mein {p(second_missing_pct)}%" if second_missing_category else "")
                    + ". Yeh descriptive pattern hai, cause-effect proof nahi."
                )
            if lang == "german":
                return (
                    f"Analyse aller **{n(total)}** verfügbaren Investitionsdatensätze: **{top_source}** ist die häufigste Finanzierungsquelle "
                    f"({n(top_source_count)}; {p(top_source_share)}%). **{top_category}** ist die größte Kategorie "
                    f"({n(top_category_count)}; {p(top_category_share)}%). Eigenmittel erscheinen bei **{n(own_total)}** Datensätzen "
                    f"({p(own_share)}%). Kredite konzentrieren sich am stärksten auf **{borrowing_category}** "
                    f"({n(borrowing_count)} von {n(borrowing_total)}; {p(borrowing_pct)}%). Leasing konzentriert sich auf "
                    f"**{leasing_category}** ({n(leasing_count)} von {n(leasing_total)}; {p(leasing_pct)}%). "
                    f"Die Finanzierungsquelle ist bei **{n(unknown_total)}** Datensätzen ({p(unknown_share)}%) unbekannt. "
                    f"Der Anteil unbekannter Finanzierungsangaben innerhalb der Kategorie ist bei {first_missing_category} am höchsten ({p(first_missing_pct)}%)"
                    + (f" und danach bei {second_missing_category} ({p(second_missing_pct)}%)" if second_missing_category else "")
                    + ". Dies sind beschreibende Zusammenhänge, keine Kausalität."
                )
            return (
                f"Across all **{n(total)}** available investment records, **{top_source}** is the most common funding source: "
                f"**{n(top_source_count)}** ({p(top_source_share)}%). **{top_category}** is the largest investment category: "
                f"**{n(top_category_count)}** ({p(top_category_share)}%). Own funding accounts for **{p(own_share)}%** of all records; "
                f"within **{top_category}**, it accounts for **{n(top_category_own_count)}** records ({p(top_category_own_pct)}%). "
                f"Borrowings are most concentrated in **{borrowing_category}** "
                f"(**{n(borrowing_count)} of {n(borrowing_total)}** borrowing-funded records; {p(borrowing_pct)}%). "
                f"Leasing is most concentrated in **{leasing_category}** (**{n(leasing_count)} of {n(leasing_total)}** leasing records; "
                f"{p(leasing_pct)}%). Funding is marked **Unknown** for **{n(unknown_total)}** records ({p(unknown_share)}%). "
                f"The highest within-category unknown-funding shares are **{first_missing_category}** ({p(first_missing_pct)}%)"
                + (f" and **{second_missing_category}** ({p(second_missing_pct)}%). " if second_missing_category else ". ")
                + "These are descriptive associations, not evidence of causation."
            )

        if intent.get("intent_type") == "by_region_count":
            # The query may be limited to the top N regions. Never use the
            # sum of those returned rows as the denominator for an overall
            # percentage; it is only the top-N subtotal, not the table total.
            ranked = df[["region", "investment_count"]].copy()
            ranked["investment_count"] = pd.to_numeric(
                ranked["investment_count"], errors="coerce"
            ).fillna(0)
            ranked = ranked.sort_values("investment_count", ascending=False)
            entries = [
                f"**{row.region}**: **{format_count(row.investment_count, currency_fmt)}**"
                for row in ranked.itertuples(index=False)
            ]
            if lang == "hindi":
                return "निवेशों की संख्या के आधार पर शीर्ष क्षेत्र:\n" + "\n".join(
                    f"{index}. {entry}" for index, entry in enumerate(entries, 1)
                )
            if lang == "hinglish":
                return "Investment count ke hisaab se top regions:\n" + "\n".join(
                    f"{index}. {entry}" for index, entry in enumerate(entries, 1)
                )
            if lang == "german":
                return "Top-Regionen nach Anzahl der Investitionen:\n" + "\n".join(
                    f"{index}. {entry}" for index, entry in enumerate(entries, 1)
                )
            return "Top regions by investment count:\n" + "\n".join(
                f"{index}. {entry}" for index, entry in enumerate(entries, 1)
            )

        rows  = len(df)
        cols  = list(df.columns)
        fc    = intent.get("fy_col") or "budget_fy_2526"
        fyl   = _fy_label(fc, lang)

        # Find best numeric col — financial first, count as fallback
        num_col = next((c for c in cols if any(x in c.lower() for x in
                        ["budget","plan","total","eur","amount","value","avg"]
                        ) and pd.to_numeric(df[c], errors="coerce").notna().any()), None)
        if num_col is None:
            num_col = next((c for c in cols if "count" in c.lower()
                           and pd.to_numeric(df[c], errors="coerce").notna().any()), None)

        # Find VARYING categorical col
        cat_col = None
        for c in cols:
            if c == num_col: continue
            if pd.to_numeric(df[c], errors="coerce").notna().all(): continue
            if df[c].nunique() > 1:
                cat_col = c
                break
        if cat_col is None:
            cat_col = next((c for c in cols if not pd.to_numeric(df[c], errors="coerce").notna().all()), cols[0])

        cnt_col = next((c for c in cols if "count" in c.lower() and c != num_col), None)

        # Single scalar
        if df.shape == (1, 1):
            val = df.iloc[0, 0]
            col = cols[0].lower()
            if "count" in col or "investment" in col:
                n = int(float(val))
                return {
                    "english":  f"**{format_count(n, currency_fmt)}** investments found.",
                    "hindi":    f"कुल **{format_count(n, currency_fmt)}** निवेश मिले।",
                    "hinglish": f"Total **{format_count(n, currency_fmt)}** investments mile!",
                    "german":   f"Insgesamt **{format_count(n, currency_fmt)}** Investitionen gefunden.",
                }.get(lang, f"**{format_count(n, currency_fmt)}** investments found.")
            else:
                fv = format_large_number(val, currency_fmt)
                return {
                    "english":  f"Total: **{fv}** ({fyl})",
                    "hindi":    f"कुल: **{fv}** ({fyl})",
                    "hinglish": f"Total banta hai: **{fv}** ({fyl})",
                    "german":   f"Gesamt: **{fv}** ({fyl})",
                }.get(lang, f"Total: **{fv}** ({fyl})")

        if not num_col or not cat_col:
            return {
                "english":  f"_{format_count(rows, currency_fmt)} records returned._",
                "hindi":    f"_{format_count(rows, currency_fmt)} रिकॉर्ड मिले।_",
                "hinglish": f"_{format_count(rows, currency_fmt)} records mile._",
                "german":   f"_{format_count(rows, currency_fmt)} Einträge._",
            }.get(lang, f"_{rows} records returned._")

        numeric  = pd.to_numeric(df[num_col], errors="coerce").fillna(0)
        total    = numeric.sum()
        top_row  = df.iloc[0]
        top_val  = float(top_row[num_col]) if num_col in top_row.index else 0

        def _fmt_date(val):
            try:
                from datetime import datetime
                return datetime.strptime(str(val), "%Y-%m-%d").strftime("%B %Y")
            except Exception:
                return str(val)
        top_lbl = _fmt_date(top_row[cat_col]) if cat_col == "period_date" else str(top_row[cat_col])
        top_pct  = (top_val / total * 100) if total > 0 else 0
        is_count = "count" in num_col.lower() or "investment_count" in num_col.lower()

        lines = []
        if total > 0:
            if is_count:
                lines.append({
                    "english":  f"**{top_lbl}** leads with **{format_count(top_val, currency_fmt)}** investments ({format_decimal(top_pct, currency_fmt)}% of {format_count(total, currency_fmt)} total).",
                    "hindi":    f"**{top_lbl}** सबसे आगे — **{format_count(top_val, currency_fmt)}** निवेश ({format_decimal(top_pct, currency_fmt)}%)।",
                    "hinglish": f"**{top_lbl}** top pe hai — **{format_count(top_val, currency_fmt)}** investments ({format_decimal(top_pct, currency_fmt)}%).",
                    "german":   f"**{top_lbl}** führt mit **{format_count(top_val, currency_fmt)}** Investitionen ({format_decimal(top_pct, currency_fmt)}%).",
                }.get(lang, f"**{top_lbl}** leads with **{int(top_val):,}**."))
            else:
                intent_type = intent.get("intent_type")
                if intent_type == "average":
                    summary_text = {
                        "english":  f"**{top_lbl}** has the highest average at **{fmt(top_val, currency_fmt)}**.",
                        "hindi":    f"**{top_lbl}** का औसत सबसे अधिक है: **{fmt(top_val, currency_fmt)}**।",
                        "hinglish": f"**{top_lbl}** ka average sabse high hai: **{fmt(top_val, currency_fmt)}**.",
                        "german":   f"**{top_lbl}** hat den höchsten Durchschnitt mit **{fmt(top_val, currency_fmt)}**.",
                    }.get(lang, f"**{top_lbl}** has the highest average: **{fmt(top_val, currency_fmt)}**.")
                elif intent_type in {"top_n", "by_plant", "by_customer_budget", "threshold", "description_search"}:
                    summary_text = {
                        "english":  f"**{top_lbl}** leads with **{fmt(top_val, currency_fmt)}** ({format_decimal(top_pct, currency_fmt)}% of the returned results).",
                        "hindi":    f"**{top_lbl}** सबसे आगे — **{fmt(top_val, currency_fmt)}** (दिखाए गए परिणामों का {format_decimal(top_pct, currency_fmt)}%)।",
                        "hinglish": f"**{top_lbl}** top pe — **{fmt(top_val, currency_fmt)}** (returned results ka {format_decimal(top_pct, currency_fmt)}%).",
                        "german":   f"**{top_lbl}** führt mit **{fmt(top_val, currency_fmt)}** ({format_decimal(top_pct, currency_fmt)}% der angezeigten Ergebnisse).",
                    }.get(lang, f"**{top_lbl}** leads with **{fmt(top_val, currency_fmt)}**.")
                elif intent_type == "by_fiscal_year":
                    summary_text = {
                        "english":  f"**{top_lbl}** leads with **{fmt(top_val, currency_fmt)}** ({format_decimal(top_pct, currency_fmt)}% of the combined five-year total of {fmt(total, currency_fmt)}).",
                        "hindi":    f"**{top_lbl}** सबसे आगे — **{fmt(top_val, currency_fmt)}** (पाँचों वर्षों के संयुक्त कुल {fmt(total, currency_fmt)} का {format_decimal(top_pct, currency_fmt)}%)।",
                        "hinglish": f"**{top_lbl}** top pe — **{fmt(top_val, currency_fmt)}** (combined five-year total {fmt(total, currency_fmt)} ka {format_decimal(top_pct, currency_fmt)}%).",
                        "german":   f"**{top_lbl}** führt mit **{fmt(top_val, currency_fmt)}** ({format_decimal(top_pct, currency_fmt)}% der kombinierten Fünfjahressumme von {fmt(total, currency_fmt)}).",
                    }.get(lang, f"**{top_lbl}** leads with **{fmt(top_val, currency_fmt)}**.")
                else:
                    summary_text = {
                        "english":  f"**{top_lbl}** leads with **{fmt(top_val, currency_fmt)}** ({format_decimal(top_pct, currency_fmt)}% of {fyl} total of {fmt(total, currency_fmt)}).",
                        "hindi":    f"**{top_lbl}** सबसे आगे — **{fmt(top_val, currency_fmt)}** ({fyl} कुल {fmt(total, currency_fmt)} का {format_decimal(top_pct, currency_fmt)}%)।",
                        "hinglish": f"**{top_lbl}** top pe — **{fmt(top_val, currency_fmt)}** ({fyl} total {fmt(total, currency_fmt)} ka {format_decimal(top_pct, currency_fmt)}%).",
                        "german":   f"**{top_lbl}** führt mit **{fmt(top_val, currency_fmt)}** ({format_decimal(top_pct, currency_fmt)}% des {fyl}-Gesamts von {fmt(total, currency_fmt)}).",
                    }.get(lang, f"**{top_lbl}** leads with **{fmt(top_val, currency_fmt)}**.")
                lines.append(summary_text)

        if rows >= 2:
            r2  = df.iloc[1]
            v2  = float(r2[num_col]) if num_col in r2.index else 0
            l2  = _fmt_date(r2[cat_col]) if cat_col == "period_date" else str(r2[cat_col])
            p2  = (v2 / total * 100) if total > 0 else 0
            v2s = f"{format_count(v2, currency_fmt)}" if is_count else fmt(v2, currency_fmt)
            if intent.get("intent_type") == "average":
                second_text = {
                    "english":  f"**{l2}** has the second-highest average at **{v2s}**.",
                    "hindi":    f"**{l2}** का औसत दूसरा सबसे अधिक है: **{v2s}**।",
                    "hinglish": f"**{l2}** ka average second-highest hai: **{v2s}**.",
                    "german":   f"**{l2}** hat den zweithöchsten Durchschnitt mit **{v2s}**.",
                }.get(lang, f"**{l2}** has the second-highest average at **{v2s}**.")
            else:
                share_context = (
                    "of the combined five-year total"
                    if intent.get("intent_type") == "by_fiscal_year" else
                    "of the returned results"
                    if intent.get("intent_type") in {"top_n", "by_plant", "by_customer_budget", "threshold", "description_search"} else
                    "of the total"
                )
                second_text = {
                    "english":  f"**{l2}** is second at **{v2s}** ({format_decimal(p2, currency_fmt)}% {share_context}).",
                    "hindi":    f"**{l2}** दूसरे स्थान पर — **{v2s}** ({format_decimal(p2, currency_fmt)}%)।",
                    "hinglish": f"**{l2}** second hai — **{v2s}** ({format_decimal(p2, currency_fmt)}%).",
                    "german":   f"**{l2}** liegt an zweiter Stelle mit **{v2s}** ({format_decimal(p2, currency_fmt)}%).",
                }.get(lang, f"**{l2}** is second at **{v2s}** ({format_decimal(p2, currency_fmt)}%).")
            lines.append(second_text)

        if cnt_col and cnt_col in df.columns and not is_count:
            top_cnt = int(top_row[cnt_col]) if cnt_col in top_row.index else 0
            lines.append({
                "english":  f"_{rows} groups · {top_lbl} has {top_cnt:,} projects._",
                "hindi":    f"_{rows} समूह · {top_lbl} के {top_cnt:,} प्रोजेक्ट।_",
                "hinglish": f"_{rows} groups · {top_lbl} ke {top_cnt:,} projects._",
                "german":   f"_{rows} Gruppen · {top_lbl} hat {top_cnt:,} Projekte._",
            }.get(lang, f"_{rows} groups._"))
        else:
            lines.append({
                "english":  f"_{rows} records returned._",
                "hindi":    f"_{rows} रिकॉर्ड मिले।_",
                "hinglish": f"_{rows} records mile._",
                "german":   f"_{rows} Einträge._",
            }.get(lang, f"_{rows} records._"))

        # Comparison special
        _FY_LABEL_MAP = {
            "budget_fy_2526": "FY 2025/26", "budget_fy_2627": "FY 2026/27",
            "plan_fy_2728": "FY 2027/28",   "plan_fy_2829": "FY 2028/29",
            "plan_fy_2930": "FY 2029/30",
        }
        if rows == 2 and intent.get("compare") and num_col:
            v1 = float(df.iloc[0][num_col])
            v2 = float(df.iloc[1][num_col])
            l1 = str(df.iloc[0][cat_col])
            l2 = str(df.iloc[1][cat_col])
            l1 = _FY_LABEL_MAP.get(l1, l1)
            l2 = _FY_LABEL_MAP.get(l2, l2)
            diff = abs(v1 - v2)
            if v2 > 0:
                ratio  = v1 / v2
                bigger = l1 if v1 > v2 else l2
                lines  = [{
                    "english":  f"**{l1}** ({fmt(v1, currency_fmt)}) vs **{l2}** ({fmt(v2, currency_fmt)}) — **{bigger}** is **{format_decimal(ratio, currency_fmt)}×** larger, difference of {fmt(diff, currency_fmt)}.",
                    "hindi":    f"**{l1}** ({fmt(v1, currency_fmt)}) बनाम **{l2}** ({fmt(v2, currency_fmt)}) — **{bigger}** **{format_decimal(ratio, currency_fmt)}×** बड़ा, अंतर {fmt(diff, currency_fmt)}।",
                    "hinglish": f"**{l1}** ({fmt(v1, currency_fmt)}) vs **{l2}** ({fmt(v2, currency_fmt)}) — **{bigger}** **{format_decimal(ratio, currency_fmt)}×** bada, difference {fmt(diff, currency_fmt)}.",
                    "german":   f"**{l1}** ({fmt(v1, currency_fmt)}) vs. **{l2}** ({fmt(v2, currency_fmt)}) — **{bigger}** ist **{format_decimal(ratio, currency_fmt)}×** größer, Differenz {fmt(diff, currency_fmt)}.",
                }.get(lang, f"**{l1}** vs **{l2}**")]

        return "\n\n".join(lines) if lines else {
            "english":  f"_{rows} records returned._",
            "hindi":    f"_{rows} रिकॉर्ड।_",
            "hinglish": f"_{rows} records._",
            "german":   f"_{rows} Einträge._",
        }.get(lang, f"_{rows} records._")

    except Exception:
        return f"_{len(df)} records returned._"


# ── CHART BUILDER ──────────────────────────────────────────

def build_chart(df: pd.DataFrame, intent: dict):
    try:
        if df is None or len(df) == 0 or len(df.columns) < 2:
            return None
        if intent.get("intent_type") in ("list_detail", "description_search", "category_funding_relationship", "funding_distribution"):
            return None

        cat_col = None
        for c in df.columns:
            if pd.to_numeric(df[c], errors="coerce").notna().all(): continue
            if df[c].nunique() > 1:
                cat_col = c; break
        if cat_col is None:
            cat_col = df.columns[0]

        num_col = next(
            (c for c in df.columns if c != cat_col and
             pd.to_numeric(df[c], errors="coerce").notna().any()), None
        )
        if num_col is None:
            return None

        labels = df[cat_col].astype(str).tolist()
        values = pd.to_numeric(df[num_col], errors="coerce").fillna(0).tolist()
        n      = len(df)
        itype  = intent.get("intent_type", "")

        if intent.get("requested_chart"):
            chart_type = intent["requested_chart"]
        elif itype in ("cashflow", "by_fiscal_year") or "date" in cat_col.lower():
            chart_type = "line"
        elif itype == "compare":
            chart_type = "bar"
        elif n <= 6 and itype not in ("top_n","by_company_count","by_region_count","average"):
            chart_type = "pie"
        else:
            chart_type = "bar"

        return {
            "labels":     labels,
            "values":     values,
            "label_col":  str(cat_col),
            "value_col":  str(num_col),
            "chart_type": chart_type,
        }
    except Exception:
        return None


# ── CSV EXPORT ─────────────────────────────────────────────

def to_csv_bytes(df: pd.DataFrame):
    if df is None or df.empty: return None
    try:
        return df.to_csv(index=False).encode("utf-8")
    except Exception:
        return None


# ── CHATBOT CLASS ──────────────────────────────────────────

class InvestmentChatbot:

    def __init__(self, engine):
        self.engine      = engine
        self.cache       = {}
        self._memory     = deque(maxlen=10)
        self._pending    = None
        self.currency_fmt = "us"

        # Gemini setup
        self.gemini_model   = None
        self.llm_provider   = "none"
        self.llm_init_error = None   # Surfaced in sidebar for debugging
        self.gemini_status = "ready"
        self.gemini_status_message = None

        gemini_key = self._get_gemini_key()
        if not _GEMINI_SDK_AVAILABLE:
            self.llm_init_error = "SDK import failed (google.generativeai)"
            _log.error("[LLM] %s", self.llm_init_error)
        elif not gemini_key:
            self.llm_init_error = "GEMINI_API_KEY not found in secrets or env"
            _log.error("[LLM] %s", self.llm_init_error)
        else:
            try:
                genai.configure(api_key=gemini_key)
                self.gemini_model = genai.GenerativeModel("gemini-2.5-flash")
                self.llm_provider = "gemini"
                _log.info("[LLM] Gemini 2.5 Flash initialized (key len=%d)", len(gemini_key))
            except Exception as e:
                self.llm_init_error = f"init exception: {e!r}"
                _log.exception("[LLM] Gemini setup failed")

        self.gemini_available = (self.llm_provider == "gemini")

    def _get_gemini_key(self):
        """Fetch Gemini API key from Streamlit secrets or environment."""
        try:
            import streamlit as st
            if "GEMINI_API_KEY" in st.secrets:
                return st.secrets["GEMINI_API_KEY"]
        except Exception:
            pass
        return os.getenv("GEMINI_API_KEY")

    def _key(self, q):
        # Display locale changes rendered answers and tables, so it belongs in the cache key.
        cache_input = f"{q.lower().strip()}|{self.currency_fmt}"
        return hashlib.md5(cache_input.encode()).hexdigest()

    def _run_sql(self, sql: str, params=None):
        try:
            with self.engine.connect() as conn:
                # Enforce read-only execution at the PostgreSQL transaction level.
                conn.exec_driver_sql("SET TRANSACTION READ ONLY")
                # Bound query execution time so a generated SELECT cannot run indefinitely.
                conn.exec_driver_sql("SET LOCAL statement_timeout = '15s'")
                res = conn.execute(text(sql), params or {})
                return pd.DataFrame(res.fetchall(), columns=res.keys())
        except Exception as e:
            _log.error("[SQL ERROR] %s\n%s", e, sql)
            return None

    def _llm_sql(self, question: str, lang: str = "english"):
        """Generate SQL via Gemini for queries the rule-based builder missed."""
        if self.llm_provider == "none" or not self.gemini_model:
            self.gemini_status = "not_configured"
            self.gemini_status_message = self.llm_init_error or "Gemini is not configured."
            _log.warning("[LLM] _llm_sql skipped — provider=%s, err=%s",
                         self.llm_provider, self.llm_init_error)
            return None

        self.gemini_status = "ready"
        self.gemini_status_message = None

        _log.info("[LLM] _llm_sql called | q=%s", question[:120])
        q_norm = normalise(question.lower().strip())

        recent = list(self._memory)[-6:]
        ctx = "\n".join(
            f"{'User' if m['role']=='user' else 'Bot'}: {m['content']}"
            for m in recent
        ) or "None"

        lang_hint = {
            "german":   "The question is in German. Translate mentally, then write SQL.",
            "hindi":    "The question is in Hindi. Translate mentally, then write SQL.",
            "hinglish": "The question is in Hinglish (Hindi+English mix). Write SQL.",
        }.get(lang, "The question is in English.")

        prompt = f"""{SCHEMA}

LANGUAGE NOTE: {lang_hint}

RECENT CONVERSATION:
{ctx}

Original question : {question}
Normalised (hints): {q_norm}

Write a single valid PostgreSQL SELECT query. Return ONLY the SQL, nothing else.
SQL:"""

        raw_sql = None
        try:
            response = self.gemini_model.generate_content(
                prompt,
                generation_config={
                    "temperature":       0.1,
                    "max_output_tokens": 512,
                    "top_p":             0.9,
                },
            )
            raw_sql = (response.text or "").strip()
            _log.info("[LLM] Gemini returned (len=%d): %s", len(raw_sql), raw_sql[:200])
        except Exception as e:
            error_text = f"{type(e).__name__}: {e}"
            lowered = error_text.lower()
            if any(token in lowered for token in (
                "resource_exhausted", "quota exceeded", "quota has been exceeded",
                "billing", "insufficient_quota",
            )):
                self.gemini_status = "quota_exhausted"
                self.gemini_status_message = (
                    "Gemini quota appears to be exhausted. Rule-based questions "
                    "remain available, but Gemini fallback is temporarily unavailable."
                )
            elif any(token in lowered for token in (
                "429", "rate limit", "too many requests", "rate_limit_exceeded",
            )):
                self.gemini_status = "rate_limited"
                self.gemini_status_message = (
                    "Gemini is temporarily rate-limited. Please try again later; "
                    "rule-based questions can still work."
                )
            elif any(token in lowered for token in (
                "api key", "permission denied", "unauthenticated", "403", "401",
            )):
                self.gemini_status = "authentication_error"
                self.gemini_status_message = (
                    "Gemini authentication failed. Check the API key and its permissions."
                )
            else:
                self.gemini_status = "error"
                self.gemini_status_message = (
                    "Gemini fallback is temporarily unavailable. Please try again later."
                )
            _log.exception("[LLM ERROR] gemini call failed")
            return None

        if not raw_sql:
            self.gemini_status = "empty_response"
            self.gemini_status_message = "Gemini returned no SQL for this question."
            return None

        sql = re.sub(r"```sql|```", "", raw_sql).strip()
        sql = re.sub(r"^(sql|query)[:\s]+", "", sql, flags=re.I).strip()
        sql_body = sql.rstrip()
        if sql_body.endswith(";"):
            sql_body = sql_body[:-1]
        if ";" in sql_body:
            self.gemini_status = "invalid_sql"
            self.gemini_status_message = "Gemini returned multiple SQL statements; the query was rejected."
            return None
        if not sql or "unsupported" in sql.lower():
            self.gemini_status = "unsupported"
            self.gemini_status_message = "Gemini could not map this question to a supported database query."
            return None
        self.gemini_status = "ready"
        self.gemini_status_message = None
        return sql

    def _resolve_clarification(self, q: str):
        """Resolve pending year clarification — always clears pending."""
        if not self._pending:
            return None
        orig = self._pending.get("original_q","")
        self._pending = None

        ql = q.lower().strip()

        # 5-year signals FIRST
        if re.search(r'(5[\s\-]?year|5y|full\s*5|five[\s\-]year|all year|whole|full plan|poora|panch|2025[\s\-–—]2030)', ql):
            return f"__RESOLVED__total_5y_k_eur__{orig}"

        resolved_col = None
        for token, col in FY_COL_MAP.items():
            if token in ql:
                resolved_col = col
        if resolved_col:
            return f"__RESOLVED__{resolved_col}__{orig}"

        if re.search(r'(fy\s*2025|2025/26|2526|\bcurrent\b|this year)', ql):
            return f"__RESOLVED__budget_fy_2526__{orig}"
        if re.search(r'(fy\s*2026|2026/27|2627|\bnext\b|next year)', ql):
            return f"__RESOLVED__budget_fy_2627__{orig}"
        if re.search(r'(fy\s*2027|2027/28|2728)', ql):
            return f"__RESOLVED__plan_fy_2728__{orig}"
        if re.search(r'(fy\s*2028|2028/29|2829)', ql):
            return f"__RESOLVED__plan_fy_2829__{orig}"
        if re.search(r'(fy\s*2029|2029/30|2930)', ql):
            return f"__RESOLVED__plan_fy_2930__{orig}"

        return None

    def _mem(self, user_q, bot_ans):
        self._memory.append({"role":"user","content":user_q})
        self._memory.append({"role":"assistant","content":bot_ans})

    def clear_memory(self):
        self._memory.clear()
        self._pending = None
        self.cache.clear()

    def _result(self, answer, sql, df, clarification, error=None):
        fmt_df = format_df_for_display(df, self.currency_fmt)
        return {
            "answer":        answer,
            "sql":           sql,
            "chart_data":    build_chart(df, self._last_intent) if df is not None else None,
            "rows":          len(df) if df is not None else 0,
            "error":         error,
            "clarification": clarification,
            "csv_data":      to_csv_bytes(df),
            "df":            fmt_df,
            "df_raw":        df.copy() if df is not None else None,
            "gemini_status": self.gemini_status,
            "gemini_status_message": self.gemini_status_message,
        }

    # ── MAIN ──────────────────────────────────────────────
    def ask(self, question: str) -> dict:
        self._last_intent = {}
        # Keep quota/rate-limit warnings visible across turns until a later
        # successful Gemini request clears them.
        if self.gemini_status not in {"quota_exhausted", "rate_limited", "authentication_error"}:
            self.gemini_status = "ready" if self.gemini_available else "not_configured"
            self.gemini_status_message = None if self.gemini_available else self.llm_init_error
        try:
            lang  = detect_lang(question)
            q_raw = question.lower().strip()

            # Block DML keywords immediately
            if re.search(r'\b(delete|drop|truncate|insert|update|alter|create)\b', q_raw):
                res = self._result(R("unsafe", lang), None, None, False)
                self._mem(question, res["answer"])
                return res

            # Greeting (Fix #3) — before any pending clarification resolution
            if is_greeting(question) and not self._pending:
                self._last_intent = {"intent_type": "greeting"}
                res = self._result(R("greeting", lang), None, None, False)
                self._mem(question, res["answer"])
                return res

            # Resolve pending year clarification
            resolved = self._resolve_clarification(q_raw)
            if resolved and resolved.startswith("__RESOLVED__"):
                parts        = resolved.split("__", 3)
                resolved_col = parts[2]
                original_q   = parts[3] if len(parts) > 3 else question
                question = original_q
                q_raw    = original_q.lower().strip()
                q_norm   = normalise(q_raw)
                intent   = parse_intent(q_norm, q_raw)
                intent["fy_col"] = resolved_col
                self._last_intent = intent
                built = build_sql(intent, q_norm, q_raw)
                if built:
                    sql, params = built
                else:
                    sql = self._llm_sql(question, lang)
                    if sql: sql = sanitise(sql)
                    params = {}
                if not is_safe(sql):
                    answer = R("cant_answer",lang)
                    if self.gemini_status_message:
                        answer += "\n\n⚠️ **Gemini fallback status:** " + self.gemini_status_message
                    res = self._result(answer, sql, None, False)
                    self._mem(question, res["answer"])
                    return res
                df = self._run_sql(sql, params)
                if df is None:
                    res = self._result(R("sql_error",lang), sql, None, False, "SQL failed")
                    self._mem(question, res["answer"])
                    return res
                if df.empty:
                    res = self._result(R("no_data",lang), sql, None, False)
                    self._mem(question, res["answer"])
                    return res
                answer = generate_insight(df, intent, q_norm, lang, self.currency_fmt)
                res    = self._result(answer, sql, df, False)
                self._mem(question, answer)
                return res

            q_norm = normalise(q_raw)

            # Cache
            ck = self._key(question)
            if ck in self.cache:
                return self.cache[ck]

            # Out-of-scope
            if is_oos(q_norm):
                res = self._result(R("out_of_scope",lang), None, None, False)
                self._mem(question, res["answer"])
                return res

            # Actuals check
            if re.search(r'\b(actual|spent|disbursed|utilized)\b', q_norm) and \
               re.search(r'\b(invest|budget|spend|amount|exceed)\b', q_norm):
                res = self._result(R("no_actuals",lang), None, None, True)
                self._mem(question, res["answer"])
                return res

            # Status check
            if re.search(r'\b(status|approved|started|completed|not started|in progress)\b', q_norm):
                res = self._result(R("no_status",lang), None, None, True)
                self._mem(question, res["answer"])
                return res

            # Vague "show me investments" with no filter
            if re.search(r'^(show|list|display|zeig)\s+(me\s+|mir\s+)?(all\s+|alle\s+)?investments?\??$', q_norm.strip()):
                res = self._result(R("clarify_vague_show",lang), None, None, True)
                self._mem(question, res["answer"])
                return res

            # Vague "what is the total" with no context
            if re.search(r'^(what is (the )?total\??|total\??)$', q_norm.strip()):
                res = self._result(R("clarify_vague_total",lang), None, None, True)
                self._mem(question, res["answer"])
                return res

            # Parse intent
            intent = parse_intent(q_norm, q_raw)
            self._last_intent = intent

            # Financial intent without year → ask which year
            if needs_year(intent):
                self._pending = {"original_q": question}
                res = self._result(R("clarify_year",lang), None, None, True)
                self._mem(question, res["answer"])
                return res

            # Build SQL
            built = build_sql(intent, q_norm, q_raw)
            if built:
                sql, params = built
            else:
                # Rule-based gave up → try Gemini
                sql = self._llm_sql(question, lang)
                if sql: sql = sanitise(sql)
                params = {}

            # Safety — if nothing resolved, give a helpful message, not "unsafe"
            if not sql:
                if self.gemini_status == "quota_exhausted":
                    answer = (
                        "I couldn't process this question because it needs Gemini fallback, "
                        "and the Gemini API quota has been reached. Other questions supported "
                        "by the built-in rule-based system are still available."
                    )
                elif self.gemini_status == "rate_limited":
                    answer = (
                        "I couldn't process this question because Gemini fallback is temporarily "
                        "rate-limited. Built-in supported questions are still available; please try again later."
                    )
                elif self.gemini_status == "authentication_error":
                    answer = (
                        "I couldn't process this question because Gemini fallback has an API "
                        "authentication problem. Built-in supported questions are still available."
                    )
                elif self.gemini_status_message:
                    answer = R("cant_answer",lang) + "\\n\\n" + self.gemini_status_message
                else:
                    answer = R("cant_answer",lang)
                res = self._result(answer, None, None, False)
                self._mem(question, res["answer"])
                # Do not cache transient Gemini quota/rate-limit failures.
                if self.gemini_status == "ready":
                    self.cache[ck] = res
                return res

            if not is_safe(sql):
                res = self._result(R("unsafe",lang), sql, None, False)
                self._mem(question, res["answer"])
                self.cache[ck] = res
                return res

            # Execute
            df = self._run_sql(sql, params)

            if df is None:
                res = self._result(R("sql_error",lang), sql, None, False, "SQL failed")
                self._mem(question, res["answer"])
                return res

            if df.empty:
                res = self._result(R("no_data",lang), sql, None, False)
                self._mem(question, res["answer"])
                self.cache[ck] = res
                return res

            answer = generate_insight(df, intent, q_norm, lang, self.currency_fmt)
            res    = self._result(answer, sql, df, False)
            self._mem(question, answer)
            self.cache[ck] = res
            return res

        except Exception as e:
            lang = detect_lang(question) if question else "english"
            _log.exception("[ASK ERROR]")
            return self._result(R("internal_error",lang), None, None, False, str(e))
