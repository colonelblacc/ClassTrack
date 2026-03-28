"""
services/pdf_service.py — Cornell Notes PDF Generator
======================================================
Generates a formatted Cornell Notes PDF from:
  - Gemini summary chunks (key points, detailed notes, exam items)
  - Full transcript
  - Edge AI event timeline
  - Session images (thumbnails)

Uses reportlab (pure Python, no system deps).
Install: pip install reportlab pillow
"""

from pathlib import Path
from datetime import datetime
from typing import List, Optional
import os

from config import OUTPUTS_DIR
from core.session import Session
from services.gemini_service import LectureNotes


def generate_cornell_pdf(
    session:    Session,
    notes_list: List[LectureNotes],
    out_path:   Optional[Path] = None
) -> Path:
    """
    Generate Cornell Notes PDF for the session.
    Returns path to the generated PDF.
    """
    if out_path is None:
        ts       = session.started_at.strftime("%Y%m%d_%H%M%S")
        out_path = OUTPUTS_DIR / f"ClassTrack_{session.session_id}_{ts}.pdf"

    try:
        from reportlab.lib.pagesizes import A4
        from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
        from reportlab.lib.units import cm, mm
        from reportlab.lib import colors
        from reportlab.platypus import (
            SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle,
            HRFlowable, KeepTogether, Image
        )
        from reportlab.lib.enums import TA_LEFT, TA_CENTER, TA_JUSTIFY

        # ── Colours ───────────────────────────────────────────────
        NAVY    = colors.HexColor("#1e3a5f")
        BLUE    = colors.HexColor("#3b82f6")
        CYAN    = colors.HexColor("#06b6d4")
        AMBER   = colors.HexColor("#f59e0b")
        RED     = colors.HexColor("#ef4444")
        GREEN   = colors.HexColor("#22c55e")
        LIGHT   = colors.HexColor("#f0f6ff")
        PALE    = colors.HexColor("#fafbff")
        LGRAY   = colors.HexColor("#e2e8f0")
        GRAY    = colors.HexColor("#64748b")

        # ── Styles ────────────────────────────────────────────────
        styles  = getSampleStyleSheet()
        H1      = ParagraphStyle("H1",    fontName="Helvetica-Bold",
                                 fontSize=22, textColor=NAVY, spaceAfter=6)
        H2      = ParagraphStyle("H2",    fontName="Helvetica-Bold",
                                 fontSize=14, textColor=BLUE, spaceAfter=4, spaceBefore=12)
        H3      = ParagraphStyle("H3",    fontName="Helvetica-Bold",
                                 fontSize=11, textColor=NAVY, spaceAfter=3, spaceBefore=8)
        BODY    = ParagraphStyle("BODY",  fontName="Helvetica",
                                 fontSize=10, leading=14, textColor=colors.black,
                                 alignment=TA_JUSTIFY)
        SMALL   = ParagraphStyle("SMALL", fontName="Helvetica",
                                 fontSize=8,  textColor=GRAY, leading=11)
        BULLET  = ParagraphStyle("BULLET",fontName="Helvetica",
                                 fontSize=10, leading=14, leftIndent=12,
                                 bulletIndent=0, textColor=colors.black)
        EXAM    = ParagraphStyle("EXAM",  fontName="Helvetica-Bold",
                                 fontSize=10, leading=14, leftIndent=12,
                                 textColor=RED)
        CODE    = ParagraphStyle("CODE",  fontName="Courier",
                                 fontSize=9,  leading=12, leftIndent=8,
                                 textColor=NAVY, backColor=LIGHT)
        META    = ParagraphStyle("META",  fontName="Helvetica",
                                 fontSize=9,  textColor=GRAY)

        # ── Document ──────────────────────────────────────────────
        doc  = SimpleDocTemplate(
            str(out_path),
            pagesize   = A4,
            leftMargin = 2.0*cm, rightMargin  = 1.5*cm,
            topMargin  = 2.0*cm, bottomMargin = 2.0*cm,
        )
        W, H = A4
        story = []

        # ─── Cover / Header ───────────────────────────────────────
        story.append(Paragraph("ClassTrack", ParagraphStyle(
            "CT", fontName="Helvetica-Bold", fontSize=10,
            textColor=BLUE, spaceAfter=2)))

        # Title = overall topic from first summary
        title = notes_list[0].topic if notes_list else "Lecture Notes"
        story.append(Paragraph(title, H1))

        ts_str   = session.started_at.strftime("%A, %d %B %Y — %H:%M")
        dur_str  = f"{session.audio_seconds()/60:.1f} min"
        story.append(Paragraph(
            f"📅 {ts_str}  &nbsp;|&nbsp;  ⏱ Duration: {dur_str}  &nbsp;|&nbsp;  "
            f"🎙 Session: {session.session_id}  &nbsp;|&nbsp;  "
            f"📌 Events: {len(session.events)}",
            META))
        story.append(HRFlowable(width="100%", thickness=2, color=BLUE, spaceAfter=12))

        # ─── Quick Summary Box ────────────────────────────────────
        if notes_list:
            last_notes = notes_list[-1]
            summary_data = [
                [Paragraph("📋 Session Summary", ParagraphStyle(
                    "SH", fontName="Helvetica-Bold", fontSize=11, textColor=NAVY))],
                [Paragraph(last_notes.summary, BODY)],
            ]
            summary_table = Table(summary_data, colWidths=[doc.width])
            summary_table.setStyle(TableStyle([
                ("BACKGROUND", (0,0), (-1,0), LIGHT),
                ("BACKGROUND", (0,1), (-1,-1), PALE),
                ("BOX",        (0,0), (-1,-1), 1, BLUE),
                ("LINEBELOW",  (0,0), (-1,0),  1, BLUE),
                ("TOPPADDING", (0,0), (-1,-1), 8),
                ("BOTTOMPADDING",(0,0),(-1,-1),8),
                ("LEFTPADDING", (0,0),(-1,-1), 10),
            ]))
            story.append(summary_table)
            story.append(Spacer(1, 16))

        # ─── Cornell Layout: two-column ────────────────────────────
        # Left col (cue column, 35%) = key questions / exam items
        # Right col (notes column, 65%) = detailed notes
        CUE_W   = doc.width * 0.32
        NOTES_W = doc.width * 0.65
        GAP_W   = doc.width * 0.03

        for i, notes in enumerate(notes_list):
            chunk    = session.summaries[i] if i < len(session.summaries) else None
            start_m  = (chunk.start_ms / 60000) if chunk else i * 5.0
            end_m    = (chunk.end_ms   / 60000) if chunk else (i+1) * 5.0

            # Segment header
            story.append(KeepTogether([
                Paragraph(
                    f"<b>{notes.topic}</b>",
                    ParagraphStyle("SEG", fontName="Helvetica-Bold",
                                   fontSize=12, textColor=BLUE,
                                   backColor=LIGHT, borderPadding=6)),
                Paragraph(
                    f"⏱ {start_m:.1f} – {end_m:.1f} min",
                    ParagraphStyle("SEGM", fontName="Helvetica",
                                   fontSize=8, textColor=GRAY, spaceAfter=8)),
            ]))

            # Cornell row
            # Left: key points as questions + exam items
            left_items = []
            for kp in notes.key_points:
                left_items.append(Paragraph(f"• {kp}", BULLET))
                left_items.append(Spacer(1, 3))

            if notes.exam_items:
                left_items.append(Spacer(1, 6))
                left_items.append(Paragraph("⭐ EXAM", ParagraphStyle(
                    "EH", fontName="Helvetica-Bold", fontSize=9, textColor=RED)))
                for ei in notes.exam_items:
                    left_items.append(Paragraph(f"▶ {ei}", EXAM))
                    left_items.append(Spacer(1, 2))

            # Right: detailed notes
            right_items = []
            for section in notes.detailed:
                right_items.append(Paragraph(section.get("heading",""), H3))
                right_items.append(Paragraph(section.get("content",""), BODY))
                right_items.append(Spacer(1, 6))

            if notes.definitions:
                right_items.append(Paragraph("📖 Definitions", H3))
                for d in notes.definitions:
                    right_items.append(Paragraph(
                        f"<b>{d['term']}</b>: {d['definition']}", BODY))
                    right_items.append(Spacer(1, 3))

            cornell_table = Table(
                [[left_items, Spacer(GAP_W, 1), right_items]],
                colWidths=[CUE_W, GAP_W, NOTES_W]
            )
            cornell_table.setStyle(TableStyle([
                ("VALIGN",       (0,0), (-1,-1), "TOP"),
                ("LINEAFTER",    (0,0), (0,-1),  0.5, LGRAY),
                ("TOPPADDING",   (0,0), (-1,-1), 6),
                ("BOTTOMPADDING",(0,0), (-1,-1), 6),
                ("LEFTPADDING",  (0,0), (0,-1),  0),
                ("RIGHTPADDING", (2,0), (2,-1),  0),
            ]))
            story.append(cornell_table)

            # Questions row
            if notes.questions:
                q_items = [Paragraph("❓ Review Questions", ParagraphStyle(
                    "QH", fontName="Helvetica-Bold", fontSize=9, textColor=GRAY))]
                for j, q in enumerate(notes.questions, 1):
                    q_items.append(Paragraph(f"{j}. {q}", SMALL))
                q_table = Table([[q_items]], colWidths=[doc.width])
                q_table.setStyle(TableStyle([
                    ("BACKGROUND", (0,0), (-1,-1), PALE),
                    ("BOX",        (0,0), (-1,-1), 0.5, LGRAY),
                    ("TOPPADDING", (0,0), (-1,-1), 6),
                    ("BOTTOMPADDING",(0,0),(-1,-1),6),
                    ("LEFTPADDING", (0,0),(-1,-1), 10),
                ]))
                story.append(q_table)

            story.append(Spacer(1, 20))
            story.append(HRFlowable(width="100%", thickness=0.5, color=LGRAY, spaceAfter=12))

        # ─── Whiteboard & Diagrams ────────────────────────────────
        if session.image_paths:
            story.append(Paragraph("📷 Whiteboard & Diagrams", H2))
            story.append(HRFlowable(width="100%", thickness=0.5, color=LGRAY, spaceAfter=12))
            
            img_table_data = []
            row = []
            
            for img_path in session.image_paths:
                if img_path.exists():
                    try:
                        # Constrain image size to fit two side-by-side
                        img = Image(str(img_path), width=7.5*cm, height=5.5*cm)
                        row.append(img)
                        
                        # Once we have 2 images, push the row to the table
                        if len(row) == 2:
                            img_table_data.append(row)
                            row = []
                    except Exception as e:
                        print(f"[PDF] Could not load image {img_path}: {e}")
            
            # Handle an odd number of images (pad the last row)
            if row: 
                row.append(Spacer(7.5*cm, 5.5*cm))
                img_table_data.append(row)
                
            if img_table_data:
                img_table = Table(img_table_data, colWidths=[8.5*cm, 8.5*cm])
                img_table.setStyle(TableStyle([
                    ("VALIGN", (0,0), (-1,-1), "MIDDLE"),
                    ("ALIGN", (0,0), (-1,-1), "CENTER"),
                    ("BOTTOMPADDING", (0,0), (-1,-1), 15),
                ]))
                story.append(img_table)
                story.append(Spacer(1, 20))

        # ─── Event Timeline ───────────────────────────────────────
        if session.events:
            story.append(Paragraph("📌 Event Timeline", H2))
            evt_rows = [[
                Paragraph("Time", ParagraphStyle("TH", fontName="Helvetica-Bold",
                           fontSize=9, textColor=colors.white)),
                Paragraph("Type", ParagraphStyle("TH", fontName="Helvetica-Bold",
                           fontSize=9, textColor=colors.white)),
                Paragraph("Phrase", ParagraphStyle("TH", fontName="Helvetica-Bold",
                           fontSize=9, textColor=colors.white)),
                Paragraph("Conf", ParagraphStyle("TH", fontName="Helvetica-Bold",
                           fontSize=9, textColor=colors.white)),
            ]]
            for evt in session.events:
                if evt.event_type == "wake": continue   # skip wake word rows
                t = evt.timestamp_ms / 60000
                evt_rows.append([
                    Paragraph(f"{t:.1f}m", SMALL),
                    Paragraph(evt.event_type.upper(), ParagraphStyle(
                        "ET", fontName="Helvetica-Bold", fontSize=9,
                        textColor={"note":BLUE,"important":AMBER,
                                   "exam":RED,"camera":CYAN}.get(evt.event_type, GRAY))),
                    Paragraph(evt.phrase, SMALL),
                    Paragraph(f"{evt.confidence*100:.0f}%", SMALL),
                ])

            evt_table = Table(evt_rows,
                colWidths=[1.5*cm, 2.5*cm, doc.width-6.5*cm, 1.5*cm])
            evt_table.setStyle(TableStyle([
                ("BACKGROUND",    (0,0), (-1,0),  NAVY),
                ("ROWBACKGROUNDS",(0,1), (-1,-1), [colors.white, PALE]),
                ("BOX",           (0,0), (-1,-1), 0.5, LGRAY),
                ("INNERGRID",     (0,0), (-1,-1), 0.25, LGRAY),
                ("TOPPADDING",    (0,0), (-1,-1), 5),
                ("BOTTOMPADDING", (0,0), (-1,-1), 5),
                ("LEFTPADDING",   (0,0), (-1,-1), 6),
            ]))
            story.append(evt_table)
            story.append(Spacer(1, 20))

        # ─── Full Transcript ──────────────────────────────────────
        story.append(Paragraph("📝 Full Transcript", H2))
        story.append(HRFlowable(width="100%", thickness=0.5, color=LGRAY, spaceAfter=6))
        transcript = session.full_transcript or "(No transcript available)"
        # Break into paragraphs at sentence boundaries
        for para in transcript.split(". "):
            if para.strip():
                story.append(Paragraph(para.strip() + ".", BODY))
                story.append(Spacer(1, 3))

        # ─── Footer note ──────────────────────────────────────────
        story.append(Spacer(1, 20))
        story.append(HRFlowable(width="100%", thickness=0.5, color=LGRAY))
        story.append(Paragraph(
            f"Generated by ClassTrack | Session {session.session_id} | "
            f"{datetime.now().strftime('%Y-%m-%d %H:%M')}",
            ParagraphStyle("FOOT", fontName="Helvetica", fontSize=7,
                           textColor=GRAY, alignment=TA_CENTER)))

        # ─── Build PDF ────────────────────────────────────────────
        doc.build(story)
        size_kb = out_path.stat().st_size // 1024
        print(f"[PDF] Generated: {out_path.name} ({size_kb} KB)")
        return out_path

    except ImportError:
        print("[PDF] reportlab not installed — run: pip install reportlab pillow")
        # Fallback: save plain text
        txt_path = out_path.with_suffix(".txt")
        with open(txt_path, "w") as f:
            f.write(f"ClassTrack Session {session.session_id}\n")
            f.write(f"{'='*50}\n\n")
            for notes in notes_list:
                f.write(f"TOPIC: {notes.topic}\n")
                f.write(f"SUMMARY: {notes.summary}\n\n")
                f.write("KEY POINTS:\n")
                for kp in notes.key_points:
                    f.write(f"  • {kp}\n")
                f.write("\nEXAM ITEMS:\n")
                for ei in notes.exam_items:
                    f.write(f"  ▶ {ei}\n")
                f.write("\n" + "-"*40 + "\n\n")
            f.write("\nFULL TRANSCRIPT:\n")
            f.write(session.full_transcript)
        print(f"[PDF] Fallback TXT saved: {txt_path}")
        return txt_path

    except Exception as e:
        print(f"[PDF] Error: {e}")
        raise