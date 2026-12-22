"""Draws the diagrams in this folder, in the style of my learning platform.

Each .toml file here holds the words of one diagram. To change one, edit its .toml and run:

    python3 docs/diagrams/draw.py            # redraw every diagram and update its page
    python3 docs/diagrams/draw.py --check    # change nothing, and fail if anything is out of date

Every diagram is drawn twice, wide for a desktop and narrow for a phone, and follows the reader's
light or dark setting. Letters are drawn as shapes, so it looks the same on every device. The page
gets the same words as alt text, for screen readers and search. This needs Python 3.11 and nothing
else.
"""

import json
import os
import sys
import tomllib
from html import escape
from itertools import pairwise
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
FONTS = json.loads((HERE / "letters.json").read_text())

# The theme. Colors are the app's own.
STRIPS = {"blue": "#b4d2ff", "violet": "#ccb1f3", "rose": "#fdc5d3", "gold": "#fce2bc"}
BANDS = ["#fdc5d3", "#ccb1f3", "#fce2bc", "#b4d2ff"]
STYLE = (
    ".paper{fill:#fdf6eb}.card{fill:#fefbf7}.shade{fill:#c2a67a}.ink{fill:#000}.soft{fill:#4d4d4d}"
    ".line{fill:none;stroke:#000;stroke-width:2}"
    "@media(prefers-color-scheme:dark){.paper{fill:#1f1b17}.card{fill:#2b2621}.shade{fill:#54452f}"
    ".ink{fill:#f6ecdd}.soft{fill:#c9bca8}.line{stroke:#e9dcc6}}"
)
D20_EDGE = (
    "M8.4 28.9A5 5 0 0 1 10.9 24.6L47.5 3.4A5 5 0 0 1 52.5 3.4L89.1 24.6A5 5 0 0 1 91.6 28.9V71.1"
    "A5 5 0 0 1 89.1 75.4L52.5 96.6A5 5 0 0 1 47.5 96.6L10.9 75.4A5 5 0 0 1 8.4 71.1Z"
)
D20_FACES = [
    ("50,2 8.4,26 26,26", "#fdc5d3"),
    ("50,2 26,26 74,26", "#e2d2f8"),
    ("50,2 74,26 91.6,26", "#fce2bc"),
    ("8.4,26 26,26 8.4,74", "#c19cea"),
    ("26,26 8.4,74 50,78.8", "#fdc5d3"),
    ("26,26 74,26 50,78.8", "#fce2bc"),
    ("74,26 50,78.8 91.6,74", "#ccb1f3"),
    ("74,26 91.6,74 91.6,26", "#f2a6bd"),
    ("8.4,74 50,78.8 50,98", "#ddaa5b"),
    ("50,78.8 91.6,74 50,98", "#e788a7"),
]
D4_EDGE = "M10 10.5A5 5 0 0 1 17.3 6L97.1 45.5A5 5 0 0 1 97.1 54.5L17.3 94A5 5 0 0 1 10 89.5Z"
D4_FACES = [
    ("46.8,50 10,2.5 106.2,50", "#bce6be"),
    ("46.8,50 10,97.5 10,2.5", "#8cd28e"),
    ("46.8,50 106.2,50 10,97.5", "#7bc075"),
]

SIZES = {
    "wide": dict(
        width=1000,
        columns=4,
        pad=28,
        gap=36,
        title=29,
        strip=44,
        name=21,
        text=18,
        line=24,
        small=15.5,
    ),
    "narrow": dict(
        width=390,
        columns=1,
        pad=16,
        gap=36,
        title=22,
        strip=42,
        name=19.5,
        text=17,
        line=22.5,
        small=15,
    ),
}


def measure(text: str, face: str, size: float) -> float:
    glyphs, kern = FONTS[face]["glyphs"], FONTS[face]["kern"]
    units = sum(glyphs[c][0] for c in text) + sum(kern.get(a + b, 0) for a, b in pairwise(text))
    return units * size / 1000


def wrap(text: str, face: str, size: float, width: float) -> list[str]:
    """Lines that fit the width. A last line of a word or two takes some from the lines above it."""
    lines = fill(text, face, size, width)
    longest = max(measure(word, face, size) for word in text.split())
    for part in range(98, 60, -2):
        if len(lines) == 1 or measure(lines[-1], face, size) >= width * 0.3:
            break
        if longest > width * part / 100:
            break
        tighter = fill(text, face, size, width * part / 100)
        if len(tighter) > len(lines):
            break
        lines = tighter
    return lines


def fill(text: str, face: str, size: float, width: float) -> list[str]:
    lines = [""]
    for word in text.split():
        if measure(word, face, size) > width:
            raise SystemExit(f"'{word}' is too long to fit")
        longer = f"{lines[-1]} {word}".strip()
        if measure(longer, face, size) <= width:
            lines[-1] = longer
        else:
            lines.append(word)
    return lines


class Picture:
    def __init__(self) -> None:
        self.parts: list[str] = []
        self.letters: dict[str, str] = {}

    def text(
        self, x: float, y: float, text: str, face: str, size: float, style: str = 'class="ink"'
    ) -> None:
        """One line of text with its left end at x and its baseline at y."""
        glyphs, kern = FONTS[face]["glyphs"], FONTS[face]["kern"]
        at, before, uses = 0, "", []
        for char in text:
            at += kern.get(before + char, 0)
            name = f"{face[0]}{ord(char):x}"
            if glyphs[char][1]:
                self.letters[name] = glyphs[char][1]
                uses.append(f'<use href="#{name}" x="{at}"/>')
            at, before = at + glyphs[char][0], char
        place = f"translate({x:.1f} {y:.1f})scale({size / 1000})"
        self.parts.append(f'<g {style} transform="{place}">{"".join(uses)}</g>')

    def box(self, x: float, y: float, width: float, height: float, attrs: str) -> None:
        self.parts.append(
            f'<rect x="{x:.1f}" y="{y:.1f}" width="{width:.1f}" height="{height:.1f}" {attrs}/>'
        )

    def die(
        self,
        x: float,
        y: float,
        size: float,
        faces: list[tuple[str, str]],
        edge: str,
        turn: int = 0,
    ) -> None:
        """A die centered on x, y."""
        place = f"translate({x - size / 2:.1f} {y - size / 2:.1f})scale({size / 100})"
        spin = f" rotate({turn} 50 50)" if turn else ""
        drawn = "".join(f'<path d="M{p.replace(" ", "L")}Z" fill="{c}"/>' for p, c in faces)
        clip = "d4" if edge == D4_EDGE else "d20"
        self.parts.append(
            f'<g transform="{place}{spin}"><g clip-path="url(#{clip})">{drawn}</g>'
            f'<path d="{edge}" fill="none" stroke="#000" stroke-width="{180 / size:.1f}"/></g>'
        )

    def card(
        self,
        x: float,
        y: float,
        width: float,
        height: float,
        step: dict,
        number: int | None,
        s: dict,
    ) -> None:
        self.box(x + 4, y + 4, width, height, 'class="shade"')
        self.box(x, y, width, height, 'class="card"')
        self.box(x, y, width, s["strip"], f'fill="{STRIPS[step["color"]]}"')
        self.box(x, y, width, height, 'class="line"')
        self.parts.append(f'<path d="M{x:.1f} {y + s["strip"]:.1f}h{width:.1f}" class="line"/>')
        left = x + 14
        if number is not None:
            size = s["strip"] + 6
            self.die(x + 8 + size / 2, y + s["strip"] / 2, size, D20_FACES, D20_EDGE)
            digit = s["name"] + 1
            shift = measure(str(number), "heading", digit) / 2
            self.text(
                x + 8 + size / 2 - shift,
                y + s["strip"] / 2 + digit * 0.29,
                str(number),
                "heading",
                digit,
                'fill="#000"',
            )
            left = x + 18 + size
        if left + measure(step["name"], "heading", s["name"]) > x + width - 8:
            raise SystemExit(f"the name '{step['name']}' is too long for its card")
        self.text(
            left,
            y + s["strip"] / 2 + s["name"] * 0.33,
            step["name"],
            "heading",
            s["name"],
            'fill="#000"',
        )
        base = y + s["strip"] + s["line"] + 5
        for line in wrap(step["text"], "heading", s["text"], width - 28):
            self.text(x + 14, base, line, "heading", s["text"])
            base += s["line"]
        if "code" in step:
            self.text(x + 14, y + height - 13, step["code"], "body", s["small"], 'class="soft"')


def card_height(step: dict, width: float, s: dict) -> float:
    lines = len(wrap(step["text"], "heading", s["text"], width - 28))
    return s["strip"] + 24 + lines * s["line"] + (24 if "code" in step else 0)


def draw(spec: dict, shape: str) -> str:
    s = SIZES[shape]
    steps, note, flow = spec["step"], spec.get("note"), spec.get("flow", True)
    columns = min(s["columns"], spec.get("columns", 4))
    inner = s["width"] - 2 * s["pad"] - 6
    width = (inner - (columns - 1) * s["gap"]) / columns
    picture = Picture()

    y = s["pad"] - 2
    for line in wrap(spec["title"], "heading", s["title"], inner):
        y += s["title"]
        picture.text(s["pad"], y, line, "heading", s["title"])
    y += 22
    for start in range(0, len(steps), columns):
        row = steps[start : start + columns]
        height = max(card_height(step, width, s) for step in row)
        for i, step in enumerate(row):
            x = s["pad"] + i * (width + s["gap"])
            picture.card(x, y, width, height, step, start + i + 1, s)
            last = start + i + 1 == len(steps)
            if flow and not last and columns == 1:
                picture.die(
                    x + width / 2 + 2, y + height + s["gap"] / 2 + 2, 20, D4_FACES, D4_EDGE, 90
                )
            elif flow and not last and i + 1 < columns:
                picture.die(x + width + s["gap"] / 2 + 2, y + height / 2, 22, D4_FACES, D4_EDGE)
        y += height + s["gap"]
    if note:
        height = card_height(note, inner, s)
        picture.card(s["pad"], y, inner, height, note, None, s)
        y += height + s["gap"]
    total = y - s["gap"] + s["pad"] + 8

    frame = Picture()
    frame.box(6, 6, s["width"] - 6, total - 6, 'class="shade"')
    frame.box(1, 1, s["width"] - 8, total - 8, 'class="paper"')
    for i, color in enumerate(BANDS):
        frame.box(1, 2 + 2 * i, s["width"] - 8, 2, f'fill="{color}"')
    frame.box(1, 1, s["width"] - 8, total - 8, 'class="line"')
    letters = "".join(f'<path id="{k}" d="{d}"/>' for k, d in sorted(picture.letters.items()))
    clips = "".join(
        f'<clipPath id="{name}"><path d="{edge}"/></clipPath>'
        for name, edge in (("d20", D20_EDGE), ("d4", D4_EDGE))
    )
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {s["width"]} {total:.0f}" '
        f'width="{s["width"]}" height="{total:.0f}" role="img">\n'
        f"<title>{escape(spec['title'])}</title>\n"
        f"<style>{STYLE}</style>\n<defs>{letters}{clips}</defs>\n"
        + "\n".join(frame.parts + picture.parts)
        + "\n</svg>\n"
    )


def alt_text(spec: dict) -> str:
    steps = [f"{i}. {step['name']}: {step['text']}" for i, step in enumerate(spec["step"], 1)]
    note = [f"{spec['note']['name']}: {spec['note']['text']}"] if "note" in spec else []
    return escape(" ".join([f"{spec['title']}.", *steps, *note]), quote=True)


def place(page: Path, name: str, spec: dict) -> str:
    """The page's text with this diagram's image tag brought up to date between its two markers."""
    start, end = f"<!-- diagram: {name} -->", "<!-- end diagram -->"
    before, found, rest = page.read_text().partition(start)
    if not found:
        raise SystemExit(f"{page} has no '{start}' line")
    if end not in rest:
        raise SystemExit(f"{page} has no '{end}' line after '{start}'")
    folder = Path(os.path.relpath(HERE, page.parent)).as_posix()
    tag = (
        f'\n<picture>\n  <source media="(max-width: 700px)" srcset="{folder}/{name}-narrow.svg">\n'
        f'  <img src="{folder}/{name}-wide.svg" width="100%" alt="{alt_text(spec)}">\n</picture>\n'
    )
    return before + start + tag + end + rest.partition(end)[2]


def main() -> None:
    check, stale = "--check" in sys.argv[1:], []
    for source in sorted(HERE.glob("*.toml")):
        spec, name = tomllib.loads(source.read_text()), source.stem
        page = ROOT / spec["page"]
        wanted = {HERE / f"{name}-{shape}.svg": draw(spec, shape) for shape in SIZES}
        wanted[page] = place(page, name, spec)
        for path, text in wanted.items():
            if not path.exists() or path.read_text() != text:
                stale.append(str(path.relative_to(ROOT)))
                if not check:
                    path.write_text(text)
    if check and stale:
        raise SystemExit(f"out of date: {', '.join(stale)}. Run python3 docs/diagrams/draw.py")
    print(f"diagrams: {len(stale)} updated" if stale else "diagrams: up to date")


if __name__ == "__main__":
    main()
