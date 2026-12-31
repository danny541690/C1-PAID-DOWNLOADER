"""Synthetic R12 workbook. No external files or dependencies."""
import io
import unittest
import zipfile

if __package__:
    from .r12book import R, X, SERIES, inspect_book
else:
    from test1.r12book import R, X, SERIES, inspect_book


def sheet(rows):
    xml = f'<worksheet xmlns="{X[1:-1]}"><sheetData>'
    for n, row in enumerate(rows, 6):
        xml += f'<row r="{n}">'
        for col, value in row.items():
            typ = "str" if isinstance(value, str) else "n"
            xml += f'<c r="{col}{n}" t="{typ}"><v>{value}</v></c>'
        xml += '</row>'
    return (xml+'</sheetData></worksheet>').encode()


def example(count=1, formula=False):
    stream = io.BytesIO()
    titles = ["總覽"] + list(SERIES) + [f"other{i}" for i in range(11)]
    docs = {}
    rows = [{"B":"代號","G":"筆數"}]
    rels, sheets = "", ""
    for n, title in enumerate(titles, 1):
        name = f"xl/worksheets/sheet{n}.xml"
        rels += f'<Relationship Id="i{n}" Target="/{name}"/>'
        sheets += f'<sheet name="{title}" r:id="i{n}"/>'
        docs[name] = b"<empty/>"
        if title not in SERIES:
            continue
        headers = dict(zip("CDEFG", SERIES[title]))
        for code in headers.values():
            rows.append({"B":code[:3], "E":45000, "F":45000, "G":count, "H":title})
        values = {k:1 for k in headers}
        if title == "乾散貨":
            values["D"] = -10
        docs[name] = sheet([dict(headers,B="資料日期"), dict(values,B=45000), {"B":45001}])
        if formula:
            docs[name] = docs[name].replace(b'<v>1</v>', b'<f>1+1</f><v>1</v>')
    rows.extend({"B":f"T{n:02}"} for n in range(20))
    docs["xl/worksheets/sheet1.xml"] = sheet(rows)
    docs["xl/workbook.xml"] = (f'<workbook xmlns="{X[1:-1]}" xmlns:r="{R[1:-1]}">'
                               f'<sheets>{sheets}</sheets></workbook>').encode()
    docs["xl/_rels/workbook.xml.rels"] = f"<Relationships>{rels}</Relationships>".encode()
    with zipfile.ZipFile(stream,"w",zipfile.ZIP_DEFLATED) as z:
        for name, data in docs.items():
            z.writestr(name, data)
    return stream.getvalue()


class TestR12Book(unittest.TestCase):
    def test_missing_dates_not_filled(self):
        r = inspect_book(example())
        self.assertEqual(len(r["silver"]), 13)
        self.assertFalse(r["financial_acceptance"] or r["pit_ready"])
        self.assertEqual(r["notes"][0]["empty_cells_by_series"]["U01"], 1)
        facts = {row["metric"]:row for row in r["silver"]}
        self.assertEqual(facts["U01"]["key"], "R12:U01")
        self.assertEqual(facts["S04"]["value"], "-10")
        self.assertEqual(facts["U07"]["unit"], "PERCENT_POINT")
        self.assertEqual(facts["U01"]["member"], "xl/worksheets/sheet2.xml")
        self.assertEqual(facts["U01"]["day"], "20230315")

    def test_contract_failure(self):
        for blob in [example(count=2), example(formula=True), b"PK-invalid"]:
            result = inspect_book(blob)
            self.assertEqual(result["status"], "QUARANTINE")
            self.assertEqual(result["silver"], [])


if __name__ == "__main__":
    unittest.main()
