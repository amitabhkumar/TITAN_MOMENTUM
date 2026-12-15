from __future__ import annotations

from typing import Literal
from titan.schemas.sop_v3_models import AccessLabel, AccessStatus

TFT_SERIES_BY_EXCHANGE: dict[str, set[str]] = {
    "NSE": {"BE", "BZ", "ST"},
    "BSE": {"T", "XT", "Z", "ZP", "MT"},
}

TIGHT_PRICE_BANDS = {"2%", "5%", "2", "5"}


def circuit_print_proves_fill() -> Literal[False]:
    """SOP-11 / SOP-16: A circuit-limit print never proves an executable fill."""
    return False


def evaluate_access_restrictions(
    *,
    exchange: Literal["NSE", "BSE"],
    series: str,
    instrument_scope: Literal["CASH_EQUITY", "FNO"] = "CASH_EQUITY",
    notice_feed_verified: bool = True,
    price_band_verified: bool = True,
    price_band: str = "",
    effective_date: str = "",
    exchange_notice_ref: str = "",
    is_suspended: bool = False,
    circuit_locked: bool = False,
    asm_stage: str = "",
    gsm_stage: str = "",
    esm_stage: str = "",
    is_tft_explicit: bool = False,
    in_fno_ban: bool = False,
) -> AccessStatus:
    """
    SOP-11: Evaluate exchange access and restriction state into exact SOP labels.
    - Unverified exchange notice or price band -> 'Unknown' (fail-closed)
    - Suspended or circuit-locked -> 'Unavailable' (circuit print != fill)
    - ASM / GSM / ESM / TFT / tight band (<=5%) -> 'Constrained' (ASM != auto-ban)
    - F&O ban (fo_secban) -> applies to derivatives only, never a cash-equity ban
    """
    clean_series = series.strip().upper()
    clean_band = price_band.strip()
    clean_asm = asm_stage.strip()
    clean_gsm = gsm_stage.strip()
    clean_esm = esm_stage.strip()

    is_tft = is_tft_explicit or (clean_series in TFT_SERIES_BY_EXCHANGE.get(exchange, set()))

    surveillance_parts: list[str] = []
    if clean_asm:
        surveillance_parts.append(f"ASM {clean_asm}" if not clean_asm.upper().startswith("ASM") else clean_asm)
    if clean_gsm:
        surveillance_parts.append(f"GSM {clean_gsm}" if not clean_gsm.upper().startswith("GSM") else clean_gsm)
    if clean_esm:
        surveillance_parts.append(f"ESM {clean_esm}" if not clean_esm.upper().startswith("ESM") else clean_esm)
    combined_stage = "; ".join(surveillance_parts)

    # 1. Fail-closed Unknown if exchange notices or price bands were not verified
    if (not notice_feed_verified or not price_band_verified) and not is_suspended and not circuit_locked:
        missing_parts = []
        if not notice_feed_verified:
            missing_parts.append("exchange restriction notice feed unverified")
        if not price_band_verified:
            missing_parts.append("dated price band feed unverified")
        return AccessStatus(
            label=AccessLabel.UNKNOWN,
            exchange_notice_ref=exchange_notice_ref.strip(),
            effective_date=effective_date.strip(),
            price_band=clean_band or "UNVERIFIED",
            instrument_scope=instrument_scope,
            asm_gsm_esm_stage=combined_stage,
            tft_gross_delivery=is_tft,
            fno_ban_only=in_fno_ban,
            circuit_locked=False,
            notes=f"SOP-11 Fail-Closed Unknown: {', '.join(missing_parts)}.",
        )

    # 2. Suspended or circuit-locked -> Unavailable
    if is_suspended or circuit_locked:
        reasons = []
        if is_suspended:
            reasons.append("security suspended/halted by exchange")
        if circuit_locked:
            reasons.append("circuit-locked (circuit print never proves entry/exit fill)")
        return AccessStatus(
            label=AccessLabel.UNAVAILABLE,
            exchange_notice_ref=exchange_notice_ref.strip(),
            effective_date=effective_date.strip(),
            price_band=clean_band,
            instrument_scope=instrument_scope,
            asm_gsm_esm_stage=combined_stage,
            tft_gross_delivery=is_tft,
            fno_ban_only=in_fno_ban,
            circuit_locked=circuit_locked,
            notes="; ".join(reasons),
        )

    # 3. F&O ban on FNO instrument scope -> Constrained (fresh derivative positions barred)
    if in_fno_ban and instrument_scope == "FNO":
        return AccessStatus(
            label=AccessLabel.CONSTRAINED,
            exchange_notice_ref=exchange_notice_ref.strip(),
            effective_date=effective_date.strip(),
            price_band=clean_band,
            instrument_scope=instrument_scope,
            asm_gsm_esm_stage=combined_stage,
            tft_gross_delivery=is_tft,
            fno_ban_only=True,
            circuit_locked=False,
            notes="NSE fo_secban active: fresh F&O positions prohibited (cash equity unaffected).",
        )

    # 4. Cash-equity / general structural constraints: ASM, GSM, ESM, TFT, or tight price band (<=5%)
    constraint_notes: list[str] = []
    if combined_stage:
        constraint_notes.append(
            f"Surveillance active ({combined_stage}) — operational constraint only, NOT auto-rejection/ban"
        )
    if is_tft:
        constraint_notes.append(
            f"Trade-for-Trade (TFT, series={clean_series}): 100% gross delivery required; no intraday netting"
        )
    if clean_band in TIGHT_PRICE_BANDS:
        constraint_notes.append(f"Narrow daily price band ({clean_band})")
    if in_fno_ban and instrument_scope == "CASH_EQUITY":
        constraint_notes.append("Note: NSE fo_secban active in F&O only (cash-equity trading permitted)")

    if combined_stage or is_tft or (clean_band in TIGHT_PRICE_BANDS):
        return AccessStatus(
            label=AccessLabel.CONSTRAINED,
            exchange_notice_ref=exchange_notice_ref.strip(),
            effective_date=effective_date.strip(),
            price_band=clean_band,
            instrument_scope=instrument_scope,
            asm_gsm_esm_stage=combined_stage,
            tft_gross_delivery=is_tft,
            fno_ban_only=in_fno_ban,
            circuit_locked=False,
            notes="; ".join(constraint_notes),
        )

    # 5. No known special constraint (note F&O ban if applicable without blocking cash equity)
    base_note = "Verified exchange notices and price bands; no special cash-equity constraint."
    if in_fno_ban and instrument_scope == "CASH_EQUITY":
        base_note = "NSE fo_secban active in F&O derivatives only; cash-equity segment has no special constraint."

    return AccessStatus(
        label=AccessLabel.NO_KNOWN_CONSTRAINT, checks_complete=notice_feed_verified and price_band_verified,
        exchange_notice_ref=exchange_notice_ref.strip(),
        effective_date=effective_date.strip(),
        price_band=clean_band or "NORMAL",
        instrument_scope=instrument_scope,
        asm_gsm_esm_stage="",
        tft_gross_delivery=False,
        fno_ban_only=in_fno_ban,
        circuit_locked=False,
        notes=base_note,
    )
