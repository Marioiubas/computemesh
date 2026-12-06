# Tiles rendered frames into one contact sheet PNG, using only Blender's own
# image API (and the numpy Blender ships), so the worker needs nothing but
# Blender. Frames are found recursively under DIR and ordered by file name.
#
#   blender -b --factory-startup --python sheet.py -- DIR OUT.png
import glob
import math
import os
import sys

import bpy
import numpy as np

argv = sys.argv[sys.argv.index("--") + 1:] if "--" in sys.argv else []
if len(argv) != 2:
    sys.exit("usage: blender -b --factory-startup --python sheet.py -- DIR OUT.png")
src, out = argv

paths = sorted(glob.glob(os.path.join(src, "**", "*.png"), recursive=True),
               key=os.path.basename)
if not paths:
    sys.exit(f"no PNG frames under {src}")

tiles = []
for p in paths:
    img = bpy.data.images.load(os.path.abspath(p))
    w, h = img.size
    px = np.empty(w * h * 4, dtype=np.float32)
    img.pixels.foreach_get(px)
    tiles.append(px.reshape(h, w, 4))
h, w = tiles[0].shape[:2]
if any(t.shape[:2] != (h, w) for t in tiles):
    sys.exit("frames differ in size")

cols = math.ceil(math.sqrt(len(tiles)))
rows = math.ceil(len(tiles) / cols)
sheet = np.zeros((rows * h, cols * w, 4), dtype=np.float32)
sheet[..., 3] = 1.0
for k, t in enumerate(tiles):
    # Blender's pixel rows run bottom-up: put frame 1 in the top-left corner.
    r, c = divmod(k, cols)
    y0 = (rows - 1 - r) * h
    sheet[y0:y0 + h, c * w:(c + 1) * w] = t

img = bpy.data.images.new("sheet", cols * w, rows * h, alpha=False)
img.pixels.foreach_set(sheet.ravel())
img.filepath_raw = os.path.abspath(out)
img.file_format = "PNG"
img.save()
print(f"contact sheet {out}: {len(tiles)} frames, {cols}x{rows} grid, {cols * w}x{rows * h} px")
