"""
services/drive_service.py — Google Drive / Docs / Sheets
==========================================================
Handles all Google Workspace operations:
  - Create session folder in Drive
  - Upload WAV audio file
  - Upload JPEG images
  - Create/update Google Doc (live transcript)
  - Create/update Google Sheets (event log)
"""

import json
import time
from pathlib import Path
from typing import Optional, List
from datetime import datetime

from config import (
    GOOGLE_CREDENTIALS_JSON,
    DRIVE_FOLDER_NAME,
    SHEETS_NAME,
    DEBUG_EVENTS
)
from core.session import Session, EdgeEvent


class DriveService:
    def __init__(self):
        self._drive   = None
        self._sheets  = None
        self._docs    = None
        self._ready   = False
        self._init()

    def _init(self):
        try:
            from google.oauth2 import service_account
            from googleapiclient.discovery import build

            SCOPES = [
                "https://www.googleapis.com/auth/drive",
                "https://www.googleapis.com/auth/spreadsheets",
                "https://www.googleapis.com/auth/documents",
            ]
            creds = service_account.Credentials.from_service_account_file(
                str(GOOGLE_CREDENTIALS_JSON), scopes=SCOPES
            )
            self._drive  = build("drive",  "v3",       credentials=creds, cache_discovery=False)
            self._sheets = build("sheets", "v4",       credentials=creds, cache_discovery=False)
            self._docs   = build("docs",   "v1",       credentials=creds, cache_discovery=False)
            self._ready  = True
            print("[Drive] Google Drive/Sheets/Docs initialised OK")
        except FileNotFoundError:
            print("[Drive] WARNING: credentials.json not found — Drive disabled")
        except Exception as e:
            print(f"[Drive] WARNING: {e} — Drive disabled")

    # ── Folder ────────────────────────────────────────────────────
    def create_session_folder(self, session: Session) -> Optional[str]:
        """Create ClassTrack/Session_XXXXXX folder in Drive. Returns folder ID."""
        if not self._ready:
            print("[Drive] MOCK: would create folder")
            return None
        try:
            # Find or create root ClassTrack folder
            root_id = self._find_or_create_folder(DRIVE_FOLDER_NAME, parent=None)

            # Create session subfolder
            ts         = session.started_at.strftime("%Y-%m-%d_%H%M")
            folder_name = f"Session_{session.session_id}_{ts}"
            folder_id   = self._find_or_create_folder(folder_name, parent=root_id)

            session.drive_folder_id = folder_id
            print(f"[Drive] Session folder: {folder_name} ({folder_id})")
            return folder_id
        except Exception as e:
            print(f"[Drive] Folder error: {e}")
            return None

    def _find_or_create_folder(self, name: str, parent: Optional[str]) -> str:
        query = f"name='{name}' and mimeType='application/vnd.google-apps.folder' and trashed=false"
        if parent:
            query += f" and '{parent}' in parents"
        res = self._drive.files().list(q=query, fields="files(id,name)").execute()
        files = res.get("files", [])
        if files:
            return files[0]["id"]
        meta = {
            "name": name,
            "mimeType": "application/vnd.google-apps.folder"
        }
        if parent:
            meta["parents"] = [parent]
        f = self._drive.files().create(body=meta, fields="id").execute()
        folder_id = f["id"]
        # Share with your personal Google account
        try:
            self._drive.permissions().create(
                fileId=folder_id,
                body={
                    "type": "user",
                    "role": "writer",
                    "emailAddress": "colonelblackshawn@gmail.com"
                },
                sendNotificationEmail=False
            ).execute()
        except Exception as e:
            print(f"[Drive] Share warning: {e}")
        return folder_id

    # ── Upload files ──────────────────────────────────────────────
    def upload_file(
        self,
        local_path: Path,
        mime_type:  str,
        folder_id:  Optional[str] = None
    ) -> Optional[str]:
        """Upload a local file to Drive. Returns file ID."""
        if not self._ready:
            print(f"[Drive] MOCK: would upload {local_path.name}")
            return None
        try:
            from googleapiclient.http import MediaFileUpload
            meta = {"name": local_path.name}
            if folder_id:
                meta["parents"] = [folder_id]
            media  = MediaFileUpload(str(local_path), mimetype=mime_type)
            result = self._drive.files().create(
                body=meta, media_body=media, fields="id,webViewLink"
            ).execute()
            link = result.get("webViewLink", "")
            print(f"[Drive] Uploaded {local_path.name} → {link}")
            return result["id"]
        except Exception as e:
            print(f"[Drive] Upload error: {e}")
            return None

    # ── Google Doc (live transcript) ──────────────────────────────
    def create_transcript_doc(self, session: Session) -> Optional[str]:
        """Create a Google Doc for live transcript. Returns doc ID."""
        if not self._ready:
            return None
        try:
            ts    = session.started_at.strftime("%Y-%m-%d %H:%M")
            title = f"ClassTrack Transcript — {ts} [Session {session.session_id}]"
            doc   = self._docs.documents().create(body={"title": title}).execute()
            doc_id = doc["documentId"]

            # Move to session folder
            if session.drive_folder_id:
                self._drive.files().update(
                    fileId=doc_id,
                    addParents=session.drive_folder_id,
                    removeParents="root",
                    fields="id,parents"
                ).execute()

            session.doc_id = doc_id
            print(f"[Drive] Transcript doc created: {doc_id}")
            return doc_id
        except Exception as e:
            print(f"[Drive] Doc create error: {e}")
            return None

    def append_to_doc(self, doc_id: str, text: str):
        """Append text to the transcript document."""
        if not self._ready or not doc_id:
            return
        try:
            requests = [{
                "insertText": {
                    "location": {"index": 1},
                    "text": text + "\n"
                }
            }]
            self._docs.documents().batchUpdate(
                documentId=doc_id,
                body={"requests": requests}
            ).execute()
        except Exception as e:
            print(f"[Drive] Doc append error: {e}")

    # ── Google Sheets (event log) ─────────────────────────────────
    def create_event_sheet(self, session: Session) -> Optional[str]:
        """Create Google Sheet for event log. Returns spreadsheet ID."""
        if not self._ready:
            return None
        try:
            ts    = session.started_at.strftime("%Y-%m-%d %H:%M")
            title = f"ClassTrack Events — {ts} [Session {session.session_id}]"

            sheet = self._sheets.spreadsheets().create(body={
                "properties": {"title": title},
                "sheets": [{
                    "properties": {"title": "Events"},
                    "data": [{
                        "rowData": [{"values": [
                            {"userEnteredValue": {"stringValue": h}}
                            for h in ["Time (min)", "Event Type", "Phrase",
                                      "Confidence", "Audio Offset (bytes)",
                                      "Wall Clock", "Transcript Context"]
                        ]}]
                    }]
                }]
            }).execute()

            sheets_id = sheet["spreadsheetId"]

            # Move to session folder
            if session.drive_folder_id:
                self._drive.files().update(
                    fileId=sheets_id,
                    addParents=session.drive_folder_id,
                    removeParents="root",
                    fields="id,parents"
                ).execute()

            # Format header row
            self._sheets.spreadsheets().batchUpdate(
                spreadsheetId=sheets_id,
                body={"requests": [{
                    "repeatCell": {
                        "range": {"sheetId": 0, "startRowIndex": 0, "endRowIndex": 1},
                        "cell": {
                            "userEnteredFormat": {
                                "backgroundColor": {"red": 0.23, "green": 0.51, "blue": 0.97},
                                "textFormat": {"bold": True, "foregroundColor": {"red":1,"green":1,"blue":1}},
                            }
                        },
                        "fields": "userEnteredFormat"
                    }
                }]}
            ).execute()

            session.sheets_id = sheets_id
            print(f"[Drive] Event sheet created: {sheets_id}")
            return sheets_id
        except Exception as e:
            print(f"[Drive] Sheet create error: {e}")
            return None

    def log_event_to_sheet(
        self,
        sheets_id: str,
        evt:       EdgeEvent,
        context:   str = ""
    ):
        """Append one event row to the Sheets log."""
        if not self._ready or not sheets_id:
            return
        try:
            time_min    = evt.timestamp_ms / 60000
            confidence  = f"{evt.confidence*100:.0f}%"
            row = [
                f"{time_min:.2f}",
                evt.event_type.upper(),
                evt.phrase,
                confidence,
                str(evt.audio_offset),
                evt.wall_time,
                context[:200] if context else ""
            ]
            self._sheets.spreadsheets().values().append(
                spreadsheetId=sheets_id,
                range="Events!A1",
                valueInputOption="USER_ENTERED",
                body={"values": [row]}
            ).execute()
            if DEBUG_EVENTS:
                print(f"[Sheets] Logged event: {evt.event_type} at {time_min:.1f}min")
        except Exception as e:
            print(f"[Drive] Sheet log error: {e}")

    def log_summary_to_sheet(
        self,
        sheets_id: str,
        topic:     str,
        key_points: List[str],
        start_min:  float,
        end_min:    float
    ):
        """Log a Gemini summary chunk to Sheets."""
        if not self._ready or not sheets_id:
            return
        try:
            # Append to a 'Summaries' tab if it exists, else create
            row = [
                f"{start_min:.1f} – {end_min:.1f}",
                topic,
                "\n".join(f"• {p}" for p in key_points)
            ]
            self._sheets.spreadsheets().values().append(
                spreadsheetId=sheets_id,
                range="Events!A1",
                valueInputOption="USER_ENTERED",
                body={"values": [["---SUMMARY---", f"{start_min:.1f}min", topic,
                                  " | ".join(key_points[:3])]]}
            ).execute()
        except Exception as e:
            print(f"[Drive] Summary log error: {e}")


# ── Singleton ─────────────────────────────────────────────────────────────────
_drive: Optional[DriveService] = None

def get_drive() -> DriveService:
    global _drive
    if _drive is None:
        _drive = DriveService()
    return _drive
