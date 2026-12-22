"""Render README GIFs: dark diagram with glowing nodes.

Run: python scripts/make_readme_gifs.py
Numbers shown match the seeded demo output (seed 42).
"""
from PIL import Image, ImageDraw, ImageFont, ImageFilter
import math, os

W, H = 960, 480
BG = (10, 14, 28)
INK = (235, 240, 255)
MUTED = (150, 163, 190)
FONT = "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"
BOLD = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"


def font(size, bold=False):
    return ImageFont.truetype(BOLD if bold else FONT, size)


def base(title, chip):
    img = Image.new("RGB", (W, H), BG)
    d = ImageDraw.Draw(img, "RGBA")
    for x in range(24, W, 36):
        for y in range(24, H, 36):
            d.ellipse([x, y, x + 2, y + 2], fill=(40, 52, 84, 255))
    d.text((40, 32), title, font=font(30, True), fill=INK)
    tw = d.textlength(chip, font=font(17, True))
    d.rounded_rectangle([W - tw - 64, 30, W - 40, 68], 19,
                        fill=(16, 42, 38, 255), outline=(52, 211, 153, 255), width=2)
    d.text((W - tw - 52, 39), chip, font=font(17, True), fill=(110, 231, 183))
    return img


def node(img, cx, cy, label, sub, color, state):
    # state: 0 dim, 1 active glowing, 2 done
    glow = Image.new("RGBA", (W, H), (0, 0, 0, 0))
    gd = ImageDraw.Draw(glow)
    if state == 1:
        gd.rounded_rectangle([cx - 88, cy - 52, cx + 88, cy + 52], 18,
                             fill=color + (120,))
        glow = glow.filter(ImageFilter.GaussianBlur(18))
        img.paste(Image.alpha_composite(img.convert("RGBA"), glow).convert("RGB"), (0, 0))
    d = ImageDraw.Draw(img, "RGBA")
    fill = (22, 30, 52) if state else (16, 21, 38)
    outline = color if state else (58, 70, 98)
    d.rounded_rectangle([cx - 82, cy - 46, cx + 82, cy + 46], 16,
                        fill=fill, outline=outline, width=3 if state == 1 else 2)
    tc = INK if state else MUTED
    tw = d.textlength(label, font=font(19, True))
    d.text((cx - tw / 2, cy - 30), label, font=font(19, True), fill=tc)
    tw = d.textlength(sub, font=font(14))
    d.text((cx - tw / 2, cy + 2), sub, font=font(14), fill=MUTED)
    if state == 2:
        d.ellipse([cx + 58, cy - 58, cx + 86, cy - 30], fill=(52, 211, 153))
        d.line([cx + 65, cy - 44, cx + 71, cy - 37], fill=(8, 30, 22), width=3)
        d.line([cx + 71, cy - 37, cx + 80, cy - 51], fill=(8, 30, 22), width=3)
    return img


def edge(img, x1, y1, x2, y2, color, pulse=None):
    d = ImageDraw.Draw(img, "RGBA")
    d.line([x1, y1, x2, y2], fill=color + (200,), width=3)
    ang = math.atan2(y2 - y1, x2 - x1)
    for da in (2.7, -2.7):
        d.line([x2, y2, x2 + 13 * math.cos(ang + da),
                y2 + 13 * math.sin(ang + da)], fill=color + (255,), width=3)
    if pulse is not None:
        px, py = x1 + (x2 - x1) * pulse, y1 + (y2 - y1) * pulse
        d.ellipse([px - 7, py - 7, px + 7, py + 7], fill=(255, 255, 255))
        d.ellipse([px - 12, py - 12, px + 12, py + 12], outline=color + (160,), width=2)
    return img


def pill(img, text, frac):
    d = ImageDraw.Draw(img, "RGBA")
    d.rounded_rectangle([40, H - 76, W - 40, H - 28], 24,
                        fill=(18, 26, 46), outline=(58, 70, 98), width=2)
    d.text((64, H - 63), text, font=font(18), fill=INK)
    d.rounded_rectangle([40, H - 18, W - 40, H - 12], 3, fill=(34, 44, 70))
    if frac > 0:
        d.rounded_rectangle([40, H - 18, 40 + (W - 80) * frac, H - 12], 3,
                            fill=(52, 211, 153))
    return img


FLOW = [
    ("Postgres", "WAL changes", (96, 165, 250)),
    ("Debezium", "CDC envelope", (167, 139, 250)),
    ("Kafka", "change topics", (251, 191, 36)),
    ("Pipeline core", "dedupe, apply", (52, 211, 153)),
    ("Snowflake", "MERGE sink", (56, 189, 248)),
]
XS = [118, 300, 482, 664, 846]
CY = 215


def how_it_works():
    steps = [
        "A row changes in Postgres, Debezium captures it from the WAL",
        "The change lands on a Kafka topic as a Debezium envelope",
        "Pipeline core validates, deduplicates, and applies it",
        "Deletes remove, upserts replace, stale updates are ignored",
        "Snowflake sink MERGEs the current state, buffer kept on failure",
        "Seeded demo: 3,413 events in, 1,800 current rows out",
    ]
    frames = []
    for step, text in enumerate(steps):
        for sub in range(8):
            img = base("Streaming CDC ETL, how it works",
                       "Demo: 3,413 events, seed 42")
            active = min(step, 4) if step < 5 else 4
            for i in range(4):
                done = i < active or step == 5
                col = FLOW[i][2]
                edge(img, XS[i] + 84, CY, XS[i + 1] - 86, CY, col,
                     pulse=(sub / 7) if i == active - 1 or (step == 5 and i == 3) else None)
            for i, (label, sublabel, col) in enumerate(FLOW):
                state = 2 if (i < active or step == 5) else (1 if i == active else 0)
                img = node(img, XS[i], CY, label, sublabel, col, state)
            img = pill(img, text, (step + sub / 8) / len(steps))
            frames.append(img)
    return frames


def messy_cdc():
    steps = [
        ("Duplicate", "160 deduplicated", (251, 191, 36)),
        ("Stale update", "50 ignored", (167, 139, 250)),
        ("Malformed envelope", "3 skipped, counted", (248, 113, 113)),
        ("Delete event", "200 rows removed", (56, 189, 248)),
        ("New column", "schema change kept", (52, 211, 153)),
    ]
    frames = []
    for step, (label, result, col) in enumerate(steps):
        for sub in range(9):
            img = base("Real CDC is messy, the core handles it",
                       "1,800 current rows")
            img = node(img, 240, CY, label, "seeded demo input", col, 1)
            edge(img, 326, CY, 548, CY, col, pulse=sub / 8)
            img = node(img, 640, CY, "Pipeline core", "validate, dedupe", (52, 211, 153),
                       2 if sub > 5 else 1)
            if sub > 4:
                edge(img, 726, CY, 800, CY, (52, 211, 153), pulse=(sub - 4) / 4)
                img = node(img, 862, CY, "State", result.split()[0], (56, 189, 248),
                           2 if sub > 7 else 1)
            img = pill(img, f"{label}: {result}", (step + sub / 9) / len(steps))
            frames.append(img)
    return frames


def save(frames, path):
    pal = frames[-1].quantize(colors=128, method=Image.MEDIANCUT)
    out = [f.quantize(colors=128, palette=pal, dither=Image.NONE) for f in frames]
    out[0].save(path, save_all=True, append_images=out[1:], duration=100,
                loop=0, optimize=True)
    print(path, os.path.getsize(path), "bytes,", len(frames), "frames")


if __name__ == "__main__":
    os.makedirs("docs/assets", exist_ok=True)
    save(how_it_works(), "docs/assets/how-it-works.gif")
    save(messy_cdc(), "docs/assets/messy-cdc.gif")
