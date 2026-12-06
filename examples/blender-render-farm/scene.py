# Builds a tiny procedural scene and saves it as a .blend: a ring of
# coloured shapes on a floor, lit by a sun, with a camera that orbits once
# over the frame range. Cycles on the CPU, low resolution, few samples, so
# one frame takes seconds.
#
#   blender -b --factory-startup --python scene.py -- OUT.blend [FRAMES]
import math
import sys

import bpy

argv = sys.argv[sys.argv.index("--") + 1:] if "--" in sys.argv else []
if not argv:
    sys.exit("usage: blender -b --factory-startup --python scene.py -- OUT.blend [FRAMES]")
out = argv[0]
frames = int(argv[1]) if len(argv) > 1 else 8

# Start from an empty scene.
bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene


def material(name, rgb, roughness=0.4, metallic=0.0):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    bsdf = m.node_tree.nodes.get("Principled BSDF")
    bsdf.inputs["Base Color"].default_value = (*rgb, 1.0)
    bsdf.inputs["Roughness"].default_value = roughness
    bsdf.inputs["Metallic"].default_value = metallic
    return m


def link(obj, mat):
    obj.data.materials.append(mat)
    return obj


# Floor.
bpy.ops.mesh.primitive_plane_add(size=200)
link(bpy.context.object, material("floor", (0.8, 0.8, 0.78), roughness=0.8))

# A monkey in the middle, a ring of alternating cubes and spheres around it.
bpy.ops.mesh.primitive_monkey_add(location=(0, 0, 1.0))
monkey = bpy.context.object
monkey.rotation_euler = (math.radians(-20), 0, 0)
bpy.ops.object.shade_smooth()
mod = monkey.modifiers.new("smooth", "SUBSURF")
mod.levels = mod.render_levels = 1
link(monkey, material("gold", (1.0, 0.72, 0.25), roughness=0.25, metallic=1.0))

palette = [(0.9, 0.2, 0.2), (0.95, 0.6, 0.1), (0.2, 0.7, 0.3),
           (0.15, 0.45, 0.9), (0.55, 0.25, 0.85), (0.1, 0.75, 0.8)]
for k, rgb in enumerate(palette):
    a = 2 * math.pi * k / len(palette)
    loc = (3.2 * math.cos(a), 3.2 * math.sin(a), 0.6)
    if k % 2:
        bpy.ops.mesh.primitive_uv_sphere_add(radius=0.6, location=loc)
        bpy.ops.object.shade_smooth()
    else:
        bpy.ops.mesh.primitive_cube_add(size=1.1, location=loc, rotation=(0, 0, a))
    link(bpy.context.object, material(f"c{k}", rgb))

# Sun and sky.
bpy.ops.object.light_add(type="SUN", rotation=(math.radians(50), 0, math.radians(30)))
bpy.context.object.data.energy = 3.0
bpy.context.object.data.angle = math.radians(5)
world = bpy.data.worlds.new("sky")
world.use_nodes = True
world.node_tree.nodes["Background"].inputs["Color"].default_value = (0.5, 0.65, 0.9, 1)
world.node_tree.nodes["Background"].inputs["Strength"].default_value = 0.6
scene.world = world

# Camera on a pivot that turns once over frames 1..FRAMES (linear keys, so
# frame FRAMES+1 would equal frame 1 and the loop is seamless).
bpy.ops.object.empty_add(location=(0, 0, 0))
pivot = bpy.context.object
bpy.ops.object.camera_add(location=(0, -9, 4.5))
cam = bpy.context.object
cam.parent = pivot
track = cam.constraints.new("TRACK_TO")
track.target = monkey
scene.camera = cam

bpy.context.preferences.edit.keyframe_new_interpolation_type = "LINEAR"
pivot.rotation_euler = (0, 0, 0)
pivot.keyframe_insert("rotation_euler", index=2, frame=1)
pivot.rotation_euler = (0, 0, 2 * math.pi)
pivot.keyframe_insert("rotation_euler", index=2, frame=frames + 1)

# Render settings: small and quick.
scene.frame_start, scene.frame_end = 1, frames
scene.render.engine = "CYCLES"
scene.cycles.device = "CPU"
scene.cycles.samples = 32
scene.cycles.use_denoising = False
scene.cycles.max_bounces = 4
scene.render.resolution_x, scene.render.resolution_y = 320, 180
scene.render.resolution_percentage = 100
scene.render.image_settings.file_format = "PNG"
scene.render.use_file_extension = True

bpy.ops.wm.save_as_mainfile(filepath=out, compress=True)
print(f"saved {out}: {frames} frames, {scene.render.resolution_x}x{scene.render.resolution_y}, "
      f"{scene.render.engine} {scene.cycles.samples} samples")
