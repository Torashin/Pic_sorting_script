"""Reading workbook rows with the values Excel saved for their formulas."""

from __future__ import annotations

import zipfile
from dataclasses import dataclass, field
from xml.etree import ElementTree

import openpyxl
from openpyxl.worksheet.formula import ArrayFormula

from workflow.cells import safe_text

_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"


@dataclass
class SheetRow:
    sheet: str
    index: int
    cells: dict[str, object]  # by header; formulas are replaced by their saved values
    unreadable: dict[str, str] = field(default_factory=dict)  # header -> why it has no value

    def text(self, header: str) -> str:
        return safe_text(self.cells.get(header))

    def why_unreadable(self, *headers: str) -> str:
        return "; ".join(f"{h} {self.unreadable[h]}" for h in headers if h in self.unreadable)


def _empty_text_formulas(path: str) -> dict[str, set[str]]:
    """
    Cells whose formula gave "". openpyxl reads those the same as a formula that was
    never calculated; only the cell type in the file tells them apart.
    """
    found: dict[str, set[str]] = {}
    wb = openpyxl.load_workbook(path, read_only=True)
    try:
        with zipfile.ZipFile(path) as archive:
            for ws in wb.worksheets:
                root = ElementTree.fromstring(archive.read(ws._worksheet_path))
                found[ws.title] = {
                    cell.get("r") for cell in root.iter(f"{_NS}c")
                    if cell.get("t") == "str" and cell.find(f"{_NS}f") is not None and not cell.findtext(f"{_NS}v")
                }
    finally:
        wb.close()
    return found


def read_sheets(path: str, sheet_names: list[str]) -> dict[str, list[SheetRow]]:
    """
    Read every non-empty row. Call this before saving the workbook: openpyxl drops the
    saved formula values when it writes.
    """
    formulas = openpyxl.load_workbook(path, data_only=False)
    values = openpyxl.load_workbook(path, data_only=True)
    empty_text = _empty_text_formulas(path)
    out: dict[str, list[SheetRow]] = {}
    for name in sheet_names:
        if name not in formulas.sheetnames:
            out[name] = []
            continue
        ws, ws_values = formulas[name], values[name]
        headers = [safe_text(cell.value) for cell in ws[1]]
        rows = out[name] = []
        for index in range(2, ws.max_row + 1):
            row = SheetRow(name, index, {})
            used = False
            for column, header in enumerate(headers, start=1):
                cell = ws.cell(row=index, column=column)
                value = cell.value
                used = used or value not in (None, "")
                if isinstance(value, ArrayFormula) or (isinstance(value, str) and value.startswith("=")):
                    saved = ws_values.cell(row=index, column=column)
                    value = saved.value
                    if saved.data_type == "e":
                        row.unreadable[header] = f"is a formula error ({value})"
                        value = None
                    elif value is None and cell.coordinate not in empty_text[name]:
                        row.unreadable[header] = "is a formula with no saved value: open and save the workbook in Excel"
                row.cells[header] = value
            if used:
                rows.append(row)
    return out
