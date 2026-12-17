#!/usr/bin/env python3
"""Turn terminal captures into a GIF.

Reads the frames written by record.sh (`tmux capture-pane -e -p` output, one
file per capture, named by time in nanoseconds) and draws each one with a
monospace font. Usage: render.py FRAMES_DIR OUT.gif COLS ROWS
"""

import glob
import os
import re
import sys

from PIL import Image, ImageDraw, ImageFont

FONT_DIRS = ["/usr/share/fonts/adwaita-mono-fonts", "/usr/share/fonts/liberation-mono-fonts"]
FONT_NAMES = [("AdwaitaMono-Regular.ttf", "AdwaitaMono-Bold.ttf"), ("LiberationMono-Regular.ttf", "LiberationMono-Bold.ttf")]
FONT_SIZE = 15
BG, FG = (22, 22, 30), (205, 208, 218)
ANSI = [
    (40, 42, 54), (240, 100, 110), (130, 210, 130), (235, 200, 100),
    (120, 160, 245), (200, 140, 240), (100, 210, 220), (205, 208, 218),
    (110, 115, 135), (255, 130, 140), (160, 235, 160), (250, 225, 130),
    (150, 185, 255), (220, 170, 255), (140, 230, 240), (255, 255, 255),
]
# Still moments are shortened so the recording keeps moving.
MAX_HOLD_MS, LAST_HOLD_MS = 1400, 3000
SGR = re.compile(r"\x1b\[([0-9;]*)m|\x1b\[[0-9;?]*[A-Za-ln-z]|\x1b[()][A-Za-z0-9]|[\x0e\x0f]")
# Box-drawing characters are drawn as lines so that borders join up exactly:
# which of up, right, down, left each one reaches.
BOX = {"─": "rl", "│": "ud", "┌": "rd", "┐": "dl", "└": "ur", "┘": "ul", "├": "urd", "┤": "udl", "┬": "rdl", "┴": "url", "┼": "urdl"}


def fonts():
    for directory, (regular, bold) in zip(FONT_DIRS, FONT_NAMES):
        if os.path.exists(os.path.join(directory, regular)):
            return [ImageFont.truetype(os.path.join(directory, name), FONT_SIZE) for name in (regular, bold)]
    sys.exit("no monospace font found; edit FONT_DIRS in render.py")


def indexed(n):
    if n < 16:
        return ANSI[n]
    if n < 232:
        n -= 16
        return tuple(0 if v == 0 else 55 + 40 * v for v in (n // 36, n // 6 % 6, n % 6))
    return (8 + 10 * (n - 232),) * 3


def apply_sgr(params, style):
    codes = [int(p) if p else 0 for p in params.split(";")]
    i = 0
    while i < len(codes):
        c = codes[i]
        if c == 0:
            style.update(fg=None, bg=None, bold=False, dim=False, reverse=False)
        elif c == 1:
            style["bold"] = True
        elif c == 2:
            style["dim"] = True
        elif c == 22:
            style["bold"] = style["dim"] = False
        elif c == 7:
            style["reverse"] = True
        elif c == 27:
            style["reverse"] = False
        elif 30 <= c <= 37 or 90 <= c <= 97:
            style["fg"] = ANSI[c - 30 if c < 90 else c - 82]
        elif 40 <= c <= 47 or 100 <= c <= 107:
            style["bg"] = ANSI[c - 40 if c < 100 else c - 92]
        elif c == 39:
            style["fg"] = None
        elif c == 49:
            style["bg"] = None
        elif c in (38, 48) and i + 1 < len(codes):
            key = "fg" if c == 38 else "bg"
            if codes[i + 1] == 5 and i + 2 < len(codes):
                style[key] = indexed(codes[i + 2])
                i += 2
            elif codes[i + 1] == 2 and i + 4 < len(codes):
                style[key] = tuple(codes[i + 2 : i + 5])
                i += 4
        i += 1


def cells(text):
    """Yield (row, col, char, style) for every cell with something in it."""
    style = dict(fg=None, bg=None, bold=False, dim=False, reverse=False)
    for row, line in enumerate(text.split("\n")):
        col = at = 0
        for match in SGR.finditer(line):
            for ch in line[at : match.start()]:
                yield row, col, ch, dict(style)
                col += 1
            if match.group(1) is not None:
                apply_sgr(match.group(1), style)
            at = match.end()
        for ch in line[at:]:
            yield row, col, ch, dict(style)
            col += 1


def draw(text, cols, rows, regular, bold, cw, ch):
    image = Image.new("RGB", (cols * cw, rows * ch), BG)
    d = ImageDraw.Draw(image)
    for row, col, char, style in cells(text):
        if row >= rows or col >= cols:
            continue
        fg, bg = style["fg"] or FG, style["bg"] or BG
        if style["reverse"]:
            fg, bg = bg, fg
        if style["dim"]:
            fg = tuple((a + b) // 2 for a, b in zip(fg, bg))
        x, y = col * cw, row * ch
        if bg != BG:
            d.rectangle([x, y, x + cw - 1, y + ch - 1], fill=bg)
        if char in BOX:
            mx, my = x + cw // 2, y + ch // 2
            ends = {"u": (mx, y), "d": (mx, y + ch - 1), "l": (x, my), "r": (x + cw - 1, my)}
            for side in BOX[char]:
                d.line([(mx, my), ends[side]], fill=fg, width=1)
        elif char != " ":
            d.text((x, y), char, fill=fg, font=bold if style["bold"] else regular)
    return image


def main():
    frames_dir, out, cols, rows = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
    regular, bold = fonts()
    cw = round(regular.getlength("M"))
    ch = sum(regular.getmetrics()) + 2

    captures = []
    for path in sorted(glob.glob(os.path.join(frames_dir, "*.txt"))):
        stamp = int(os.path.basename(path)[:-4]) // 1_000_000
        text = open(path, encoding="utf-8", errors="replace").read().rstrip("\n")
        if text.strip() and (not captures or captures[-1][1] != text):
            captures.append((stamp, text))
    if not captures:
        sys.exit(f"no frames in {frames_dir}")

    durations = [min(b[0] - a[0], MAX_HOLD_MS) for a, b in zip(captures, captures[1:])] + [LAST_HOLD_MS]
    images = [draw(text, cols, rows, regular, bold, cw, ch) for _, text in captures]
    # One palette for the whole recording, so colours do not shimmer between
    # frames: pick it from every frame at once, at reduced size.
    w, h = images[0].size
    sheet = Image.new("RGB", (w // 2, h // 2 * len(images)))
    for n, image in enumerate(images):
        sheet.paste(image.resize((w // 2, h // 2), Image.Resampling.NEAREST), (0, h // 2 * n))
    palette = sheet.quantize(colors=128, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE)
    images = [image.quantize(palette=palette, dither=Image.Dither.NONE) for image in images]
    images[0].save(out, save_all=True, append_images=images[1:], duration=durations, loop=0, optimize=True)
    print(f"{out}: {len(images)} frames, {sum(durations) / 1000:.1f}s, {os.path.getsize(out) // 1024} KiB")


if __name__ == "__main__":
    main()
