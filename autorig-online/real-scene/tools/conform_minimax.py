"""Retiming and local QC for the seven MiniMax clips in the Sura take."""

import argparse
from collections import Counter
from fractions import Fraction
from itertools import groupby
from pathlib import Path
import subprocess
import sys
import tempfile

from PIL import Image, ImageDraw, ImageFont

sys.dont_write_bytecode = True
from assemble_shot import read_video


KEYS = (1, 150, 186, 222, 246, 278, 330, 450)
FPS = 30
SEAMS = tuple(frame for key in KEYS[1:-1] for frame in (key - 1, key))
OVERVIEW = (1, 48, 97, 150, 168, 186, 204, 222, 234, 246, 262, 278, 304, 330, 391, 450)
THUMB = (416, 234)
FFMPEG = ('ffmpeg', '-nostdin', '-hide_banner', '-loglevel', 'error', '-xerror')


def selection_expression(indices):
    # Long flat sums exceed FFmpeg's parser recursion limit. Collapse neighboring
    # indices and split sparse samples into small, equally sized subexpressions.
    terms = []
    for _, group in groupby(enumerate(indices), key=lambda item: item[1] - item[0]):
        values = [index for _, index in group]
        if len(values) == 1:
            terms.append(f'eq(n,{values[0]})')
        else:
            terms.append(f'between(n,{values[0]},{values[-1]})')
    return '+'.join('(' + '+'.join(terms[i:i + 12]) + ')' for i in range(0, len(terms), 12))


def decode(path, size, *, selected=None, rgb=False):
    """Yield complete decoded frames in display order, with square pixels."""
    width, height = size
    filters = []
    if selected is not None:
        expression = selection_expression(selected)
        filters.append(f"select='{expression}'")
    filters.extend([
        f'scale={width}:{height}:force_original_aspect_ratio=increase:force_divisible_by=2:flags=lanczos',
        f'crop={width}:{height}:(iw-ow)/2:(ih-oh)/2',
        'setsar=1',
    ])
    fmt = 'rgb24' if rgb else 'yuv420p'
    length = width * height * 3 // (1 if rgb else 2)
    command = [*FFMPEG, '-threads', '2', '-filter_threads', '2', '-i', str(path),
               '-map', '0:v:0', '-an', '-sn', '-dn', '-vf', ','.join(filters),
               '-fps_mode', 'passthrough', '-pix_fmt', fmt, '-f', 'rawvideo', 'pipe:1']
    with subprocess.Popen(command, stdout=subprocess.PIPE) as decoder:
        try:
            while True:
                frame = decoder.stdout.read(length)
                if not frame:
                    break
                if len(frame) != length:
                    raise ValueError(f'{path.name}: truncated video frame')
                yield frame
            if decoder.wait():
                raise ValueError(f'{path.name}: FFmpeg could not decode the video')
        finally:
            if decoder.poll() is None:
                decoder.kill()


def is_black(image):
    # Preserve low-key candlelight. Only reject frames effectively black across
    # the entire crop, allowing for compression residue in empty guide frames.
    luma = image.convert('L')
    return luma.getextrema()[1] <= 16 or sum(luma.histogram()[:10]) >= .999 * image.width * image.height


def frame_map(source, first, last):
    info = read_video(source)
    black = []
    count = 0
    for index, raw in enumerate(decode(source, (160, 90), rgb=True)):
        if is_black(Image.frombytes('RGB', (160, 90), raw)):
            black.append(index)
        count += 1
    declared = info.get('nb_frames')
    if declared and declared != 'N/A' and int(declared) != count:
        raise ValueError(f'{source.name}: expected {declared} frames, decoded {count}')
    if count - len(black) < 2:
        raise ValueError(f'{source.name}: fewer than two visible source frames')
    invalid = set(black)
    valid = [index for index in range(count) if index not in invalid]
    span = last - first
    final_take = last == KEYS[-1]
    # Use the next take's first image exactly at each shared guide. The last
    # requested scene frame is inclusive only in the final segment.
    samples = []
    candidates = valid if final_take else valid[:-1]
    for offset in range(span + int(final_take)):
        ideal = valid[0] + offset * (valid[-1] - valid[0]) / span
        samples.append(min(candidates, key=lambda index: abs(index - ideal)))
    if black:
        print(f'{source.name}: skipped {len(black)} black source frames', flush=True)
    print(f'{source.name}: {info["width"]}x{info["height"]}, {count} frames at {info["avg_frame_rate"]}'
          f' -> timeline {first}-{first + len(samples) - 1}', flush=True)
    return Counter(samples)


def encode(segments, output, size):
    width, height = size
    command = [*FFMPEG, '-f', 'rawvideo', '-pix_fmt', 'yuv420p', '-s:v', f'{width}x{height}',
               '-framerate', str(FPS), '-i', 'pipe:0', '-map', '0:v:0', '-an',
               '-c:v', 'libx264', '-crf', '15', '-preset', 'fast', '-threads', '6',
               '-pix_fmt', 'yuv420p', '-movflags', '+faststart', '-y', str(output)]
    with subprocess.Popen(command, stdin=subprocess.PIPE) as encoder:
        try:
            for source, repeats in segments:
                seen = 0
                for raw, count in zip(decode(source, size, selected=repeats), repeats.values(), strict=True):
                    for _ in range(count):
                        encoder.stdin.write(raw)
                        seen += 1
                if seen != sum(repeats.values()):
                    raise ValueError(f'{source.name}: not all requested samples were decoded')
            encoder.stdin.close()
            if encoder.wait():
                raise RuntimeError('FFmpeg could not finish the H.264 encode')
        finally:
            if encoder.poll() is None:
                encoder.kill()


def verify(output, size):
    info = read_video(output)
    if (int(info['width']), int(info['height'])) != size or Fraction(info['avg_frame_rate']) != FPS:
        raise ValueError(f'Incorrect picture size or cadence: {info}')
    if int(info['nb_frames']) != KEYS[-1] or abs(float(info['duration']) - KEYS[-1] / FPS) > .001:
        raise ValueError(f'Incorrect timeline length: {info}')
    samples = {}
    required = set(SEAMS + OVERVIEW)
    for number, raw in enumerate(decode(output, THUMB, rgb=True), 1):
        thumbnail = Image.frombytes('RGB', THUMB, raw)
        if is_black(thumbnail):
            raise ValueError(f'Black frame at timeline position {number}')
        if number in required:
            samples[number] = thumbnail
    if samples.keys() != required:
        raise ValueError('Missing review frames in the encoded video')
    return samples


def contact_sheet(samples, numbers, output, seams=False):
    width, height = THUMB
    margin, gap, label_height = 13, 8, 31
    pair_gap = 22 if seams else gap
    image_width = 4 * width + 2 * margin + 2 * gap + pair_gap
    image_height = 2 * margin + len(numbers) // 4 * (height + label_height + gap) - gap
    sheet = Image.new('RGB', (image_width, image_height), '#191a1e')
    draw = ImageDraw.Draw(sheet)
    font = ImageFont.truetype('C:/Windows/Fonts/segoeui.ttf', 18)
    for index, number in enumerate(numbers):
        row, column = divmod(index, 4)
        x = margin + column * (width + gap) + (pair_gap - gap if column >= 2 else 0)
        y = margin + row * (height + label_height + gap)
        sheet.paste(samples[number], (x, y + label_height))
        label = f'Frame {number:03d}'
        if seams:
            label += '   /   ' + ('First in' if index % 2 else 'Last out')
        draw.text((x + 2, y), label, font=font, fill='#ffab63' if number in KEYS else '#d4d5dc')
    sheet.save(output, quality=94, subsampling=0)


def conform(folder, output, width):
    if output.suffix.lower() != '.mp4':
        raise ValueError('Choose an MP4 output filename')
    if width < 160 or width % 32:
        raise ValueError('Width must be a multiple of 32 for exact 16:9 YUV 4:2:0')
    size = (width, width * 9 // 16)
    clips = [(folder / f'{a}-{b}.mp4', a, b) for a, b in zip(KEYS, KEYS[1:])]
    missing = [path.name for path, _, _ in clips if not path.is_file()]
    if missing:
        raise FileNotFoundError('Missing source clips: ' + ', '.join(missing))
    if any(path.resolve() == output.resolve() for path, _, _ in clips):
        raise ValueError('Use a separate output file to preserve the source clips')
    segments = [(path, frame_map(path, a, b)) for path, a, b in clips]
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='.conform-', dir=output.parent) as temp:
        staged = Path(temp) / output.name
        encode(segments, staged, size)
        samples = verify(staged, size)
        for tag, numbers in (('seams', SEAMS), ('overview', OVERVIEW)):
            sheet = staged.with_name(output.stem + '-' + tag + '.jpg')
            contact_sheet(samples, numbers, sheet, seams=tag == 'seams')
            sheet.replace(output.parent / sheet.name)
        staged.replace(output)
    print(f'{output}: 450 frames, 30 fps, 15.000 seconds, {size[0]}x{size[1]}, no black frames')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--folder', type=Path, required=True, help='Directory of A-B.mp4 MiniMax segments')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--width', type=int, default=1920, help='16:9 output width, default 1920')
    args = parser.parse_args()
    conform(args.folder, args.output, args.width)
