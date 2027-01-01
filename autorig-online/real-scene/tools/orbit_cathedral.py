"""Single stationary Gothic sanctuary for the Real Scene orbit, Blender 5.2.

All dimensions in metres, Z up. The action line is X=0, facing -Y. This
module only adds its own collection, with no camera, render or world changes.
"""
import math
from pathlib import Path
import random
import re

import bpy
from mathutils import Vector
import numpy as np


ROOT = Path(__file__).resolve().parents[1]
MESHES = ROOT.parent / "ASStore26/RealVolumetric/project/Assets/RealVolumetric/Samples/Meshes"
MAPS = ROOT / "public/cathedral"
PI = math.pi


def _node(tree, kind, **values):
    node = tree.nodes.new(kind)
    for name, value in values.items():
        node.inputs[name.replace("_", " ")].default_value = value
    return node


def _material(name, rgb, roughness=.54, metal=0):
    mat = bpy.data.materials.new("Orbit · " + name)
    mat.use_nodes = True
    mat.diffuse_color = (*rgb, 1)
    surface = mat.node_tree.nodes.get("Principled BSDF")
    surface.inputs["Base Color"].default_value = (*rgb, 1)
    surface.inputs["Roughness"].default_value = roughness
    surface.inputs["Metallic"].default_value = metal
    return mat


def _emission(name, rgb, strength):
    mat = bpy.data.materials.new("Orbit · " + name)
    mat.use_nodes = True
    tree = mat.node_tree
    tree.nodes.clear()
    output = _node(tree, "ShaderNodeOutputMaterial")
    emission = _node(tree, "ShaderNodeEmission", Color=(*rgb, 1), Strength=strength)
    tree.links.new(emission.outputs[0], output.inputs[0])
    if hasattr(mat.cycles, "emission_sampling"):
        mat.cycles.emission_sampling = 'NONE'
    return mat


def _mix_colors(tree, mask, low, high):
    mix = _node(tree, "ShaderNodeMixRGB")
    mix.inputs[1].default_value = (*low, 1)
    mix.inputs[2].default_value = (*high, 1)
    tree.links.new(mask, mix.inputs[0])
    return mix.outputs[0]


def _surface(name, tone, texture, scale, rough, rough_spread, relief):
    mat = _material(name, tone, rough)
    tree = mat.node_tree
    connect = tree.links.new
    pbs = tree.nodes.get("Principled BSDF")
    point = _node(tree, "ShaderNodeNewGeometry").outputs["Position"]
    coarse = _node(tree, "ShaderNodeTexNoise", Scale=.89, Detail=3.5, Roughness=.76)
    fine = _node(tree, "ShaderNodeTexNoise", Scale=27 if relief > .004 else 14, Detail=3, Roughness=.72)
    connect(point, coarse.inputs["Vector"])
    connect(point, fine.inputs["Vector"])
    tex = _node(tree, "ShaderNodeTexImage")
    tex.image = bpy.data.images.load(str(MAPS / ("Cath" + texture + "_Albedo.webp")), check_existing=True)
    tex.projection = 'BOX'
    tex.projection_blend = .2
    mapping = _node(tree, "ShaderNodeVectorMath")
    mapping.operation = 'SCALE'
    mapping.inputs["Scale"].default_value = scale
    connect(point, mapping.inputs[0])
    connect(mapping.outputs[0], tex.inputs[0])
    tone_ramp = _mix_colors(tree, coarse.outputs["Fac"], [c * .29 for c in tone], [c * 1.93 for c in tone])
    detail = _node(tree, "ShaderNodeMixRGB")
    detail.blend_type = 'MULTIPLY'
    detail.inputs[0].default_value = .72
    connect(tone_ramp, detail.inputs[1])
    connect(tex.outputs[0], detail.inputs[2])
    connect(detail.outputs[0], pbs.inputs["Base Color"])
    r = _node(tree, "ShaderNodeMapRange")
    r.inputs["From Min"].default_value = .22
    r.inputs["From Max"].default_value = .78
    r.inputs["To Min"].default_value = rough - rough_spread
    r.inputs["To Max"].default_value = rough + rough_spread
    connect(fine.outputs["Fac"], r.inputs["Value"])
    connect(r.outputs[0], pbs.inputs["Roughness"])
    bump = _node(tree, "ShaderNodeBump", Strength=.39, Distance=relief)
    connect(fine.outputs["Fac"], bump.inputs["Height"])
    connect(bump.outputs["Normal"], pbs.inputs["Normal"])
    return mat


def _leaded_window(index):
    # The opaque leadwork and transmitted moonlight are stored as one radiance map.
    # Each mathematical pane is described in window metres, preserving round roses.
    h, w = 960, 384
    y, x = np.mgrid[0:h, 0:w].astype(np.float32)
    x, y = x / w * 2 - 1, y / w * 2
    rng = np.random.default_rng(721 + index)
    size = .107 + index * .009
    a = (x + y) / size
    b = (x - y) / size
    tint = rng.uniform(.29, 1.1, (128, 128)).astype(np.float32)
    glow = tint[np.floor(a).astype(int) % 128, np.floor(b).astype(int) % 128]
    lead = (np.abs(a - np.round(a)) < .045) | (np.abs(b - np.round(b)) < .045)
    light = np.clip(.62 + .21 * np.sin(x * 15 + np.cos(y * 19)) + .18 * np.cos(y * 11), .32, 1.0)
    base = np.array([.054, .118, .223], np.float32)
    glass = base * (glow * light)[..., None]
    rhythms = [
        [(.63, .31, 8), (1.65, .54, 12), (2.77, .36, 8), (3.71, .51, 10)],
        [(.91, .47, 8), (2.30, .66, 12), (3.64, .42, 10)],
        [(.61, .31, 6), (1.47, .38, 8), (2.28, .27, 6), (3.49, .67, 12)],
    ]
    for center, radius, petals in rhythms[index]:
        r = np.hypot(x, y - center) / radius
        angle = np.arctan2(y - center, x)
        petals_mask = np.cos(angle * petals)
        petal = np.abs(r - .60) - .265 * np.maximum(0, .47 + .53 * petals_mask)
        ring = np.minimum.reduce([np.abs(r - .09), np.abs(r - .25), np.abs(r - .889), np.abs(r - 1)])
        area = r < 1
        lead[area] = (ring[area] < .018) | (np.abs(petal[area]) < .021)
        glass[area] *= np.array([.32, .45, .53])
        glass[petal < 0] = np.array([.11, .185, .244]) * light[petal < 0, None]
        glass[(r < .245) & (r > .102)] = (.176, .137, .083)
        glass[(r < 1) & (r > .90)] = (.067, .136, .222)
    lead |= (np.abs(x) > .965) | (np.abs(np.abs(x) - .89) < .013)
    glass[lead] = .0016
    glass *= np.clip(rng.normal(1, .19, (h, w, 1)), .45, 1.42)
    rgba = np.ones((h, w, 4), dtype=np.float32)
    rgba[:, :, :3] = glass
    im = bpy.data.images.new("Moonlit tracery %d" % (index + 1), width=w, height=h, float_buffer=True)
    im.pixels.foreach_set(rgba.ravel())
    im.update()
    im.pack()
    mat = _emission("Moonlit glass %d" % (index + 1), (.12, .17, .32), .71)
    tree = mat.node_tree
    tex = _node(tree, "ShaderNodeTexImage")
    tex.image = im
    tree.links.new(tex.outputs["Color"], tree.nodes.get("Emission").inputs["Color"])
    return mat


def _unity_mesh(key):
    raw = (MESHES / ("Cathedral_" + key + ".asset")).read_text(encoding="utf-8-sig")
    n = int(re.search(r"m_VertexCount: (\d+)", raw)[1])
    vertices = np.frombuffer(bytes.fromhex(re.search(r"_typelessdata: (\w+)", raw)[1]), "<f4").reshape(n, -1)
    faces = np.frombuffer(bytes.fromhex(re.search(r"m_IndexBuffer: (\w+)", raw)[1]), "<u2").reshape(-1, 3)
    # Unity Y-up becomes Blender Z-up. The permutation also reverses winding.
    return vertices[:, [0, 2, 1]], faces[:, ::-1], vertices[:, 10:12], vertices[:, [3, 5, 4]]


def _mesh(name, points, faces, material, uv=None, normals=None, smooth=False):
    data = bpy.data.meshes.new("Orbit · " + name)
    data.from_pydata(points, [], faces)
    data.update()
    if uv is not None:
        indices = np.empty(len(data.loops), dtype=np.int32)
        data.loops.foreach_get("vertex_index", indices)
        layer = data.uv_layers.new(name="UVMap")
        layer.data.foreach_set("uv", np.asarray(uv, np.float32)[indices].ravel())
    if normals is not None:
        data.polygons.foreach_set("use_smooth", np.ones(len(faces), dtype=np.bool_))
        data.normals_split_custom_set_from_vertices(normals.tolist())
    elif smooth:
        data.polygons.foreach_set("use_smooth", np.ones(len(faces), dtype=np.bool_))
    data.materials.append(material)
    return data


def _arch(half, spring, rise, segments=16):
    radius = (rise * rise + half * half) / (2 * half)
    end = math.asin(min(1, rise / radius))
    outline = []
    for side in (-1, 1):
        for i in range(segments + 1):
            if side == 1 and i == 0:
                continue
            angle = end * (i / segments if side == -1 else 1 - i / segments)
            x = side * (half - radius + math.cos(angle) * radius)
            outline.append((x, spring + radius * math.sin(angle)))
    return outline


def _profile_mesh(name, profile, material, count=20):
    points = []
    faces = []
    for radius, z in profile:
        for k in range(count):
            theta = 2 * PI * k / count
            points.append((radius * math.cos(theta), radius * math.sin(theta), z))
    for i in range(len(profile) - 1):
        for k in range(count):
            a = i * count + k
            b = i * count + (k + 1) % count
            faces.append((a, b, b + count, a + count))
    faces.append(tuple(reversed(range(count))))
    faces.append(tuple(range(len(points) - count, len(points))))
    return _mesh(name, points, faces, material, smooth=True)


class Sanctuary:
    def __init__(self, collection):
        self.group = collection
        self.random = random.Random(123704)
        self.templates = {}
        self.lamps = []
        self.stone = _surface("Weathered sandstone", (.342,.318,.282), "Stone", .54, .64, .12, .014)
        self.dark = _surface("Basalt trim", (.142,.131,.117), "Stone", .72, .56, .14, .011)
        self.ashlar = _surface("Nave ashlar", (.31,.272,.23), "Ashlar", .36, .67, .11, .012)
        self.wood = _surface("Oak", (.225,.119,.053), "Oak", .52, .41, .11, .006)
        self.floors = [_surface("Worn flagstone %d" % i, (.142*k,.111*k,.082*k), "Stone", .30,
                                 .262 + i*.009, .092, .00475) for i,k in enumerate((1.06,.95,.85,1.21))]
        self.brass = _material("Aged brass", (.52,.265,.064), .29, .83)
        self.iron = _material("Blackened bronze", (.112,.054,.018), .37, .76)
        self.soot = _material("Blackened joints", (.012,.010,.009), .78)
        self.wax = _material("Ivory wax", (.69,.51,.301), .60)
        self.wax.node_tree.nodes.get("Principled BSDF").inputs["Emission Color"].default_value = (.024,.010,.003,1)
        self.wax.node_tree.nodes.get("Principled BSDF").inputs["Emission Strength"].default_value = .5
        self.flame = _emission("Candle flame", (1,.415,.08), 46)
        self.wick = _emission("Golden wick", (1,.67,.23), 115)
        self.glass = [_leaded_window(i) for i in range(3)]
        self.linen = _surface("Aged linen", (.48,.36,.23), "Plaster", .65, .73, .06, .0015)
        self.brocade = _surface("Wine velvet", (.26,.041,.024), "Carpet", .72, .72, .08, .003)
        self.pavement = []

    def put(self, data, loc, scale=(1,1,1), angle=0, name=None):
        obj = bpy.data.objects.new(name or data.name, data)
        self.group.objects.link(obj)
        obj.location = loc
        obj.rotation_euler.z = angle
        obj.scale = scale
        return obj

    def source(self, key, location, material, scale=(1,1,1), angle=0):
        identifier = ("unity", key, material.name)
        if identifier not in self.templates:
            points, faces, uv, normals = _unity_mesh(key)
            self.templates[identifier] = _mesh(key, points.tolist(), faces.tolist(), material, uv, normals)
        return self.put(self.templates[identifier], location, scale, angle)

    def box(self, name, loc, size, material, angle=0, bevel=0):
        identifier = ("block", name, material.name, tuple(size), bevel)
        if identifier not in self.templates:
            a, b, c = [value * .5 for value in size]
            verts = [(-a,-b,-c),(a,-b,-c),(a,b,-c),(-a,b,-c),
                     (-a,-b,c),(a,-b,c),(a,b,c),(-a,b,c)]
            faces = [(0,3,2,1),(4,5,6,7),(0,1,5,4),(1,2,6,5),(2,3,7,6),(3,0,4,7)]
            self.templates[identifier] = _mesh(name, verts, faces, material)
        obj = self.put(self.templates[identifier], loc, angle=angle)
        if bevel:
            mod = obj.modifiers.new("Stone edge", "BEVEL")
            mod.width = bevel
            mod.segments = 2
            mod.harden_normals = True
        return obj

    def tube(self, name, points, radius, material, loc, angle=0, sides=8):
        identifier = (name, tuple(points), radius, material.name)
        if identifier not in self.templates:
            curve = bpy.data.curves.new("Orbit · " + name, type="CURVE")
            curve.dimensions = "3D"
            curve.resolution_u = 1
            curve.bevel_resolution = 1 if sides <= 8 else 2
            curve.bevel_depth = radius
            spline = curve.splines.new("POLY")
            spline.points.add(len(points) - 1)
            spline.points.foreach_set("co", np.asarray([(*p, 1) for p in points], np.float32).ravel())
            curve.materials.append(material)
            self.templates[identifier] = curve
        return self.put(self.templates[identifier], loc, angle=angle)

    def pane(self, name, loc, angle, half, spring, rise, material):
        key = (name, half, spring, rise, material.name)
        if key not in self.templates:
            path = [(-half,0)] + _arch(half,spring,rise) + [(half,0)]
            pts = [(x,0,z) for x,z in path]
            uvs = [(.5 + x/(2*half), z/(spring+rise)) for x,z in path]
            self.templates[key] = _mesh(name, pts, [tuple(reversed(range(len(pts))))], material, uvs)
        return self.put(self.templates[key], loc, angle=angle)

    def shrine_arch(self, loc, angle, half, shoulder, rise, decorative=False):
        for step, width, surface in ((.00,.075,self.dark),(.072,.041,self.stone),(.163,.062,self.stone)):
            path = [(-half-step,-step,.02)]
            path.extend((x,-step,z) for x,z in _arch(half+step, shoulder, rise+step))
            path.append((half+step,-step,.02))
            self.tube("Lancet surround", path, width, surface, loc, angle)
        if decorative:
            self.tube("Fine gold reveal", [(x,-.092,z) for x,z in _arch(half+.13, shoulder, rise+.13)],
                      .013, self.brass, loc, angle)

    def lamp(self, name, xyz, energy, radius, rgb):
        data = bpy.data.lights.new("Orbit · " + name, "POINT")
        data.energy = energy
        data.color = rgb
        data.shadow_soft_size = radius
        data.use_custom_distance = True
        data.cutoff_distance = 5.9
        if hasattr(data, "cycles") and hasattr(data.cycles, "max_bounces"):
            data.cycles.max_bounces = 1
        obj = self.put(data, xyz)
        self.lamps.append(obj)
        return obj

    def floor(self):
        self.box("Paving joints", (0, 0, -.075), (24, 44, .135), self.soot)
        # One geometry for all worn paving slabs. Actual narrow, recessed joints
        # break up reflected candlelight without procedural grid masks.
        vertices, faces, material_ids = [], [], []
        rng = self.random
        y = -20
        while y < 20:
            depth = rng.uniform(.91, 1.38)
            x = -12 - rng.uniform(0, 1.55)
            while x < 12:
                width = rng.uniform(1.1, 1.84)
                x0, x1, y0, y1 = x + .002, x + width - .002, y + .002, y + depth - .002
                z = rng.uniform(-.00085, 0)
                if x0 < 0 < x1 and y1 > -2.2 and y0 < 5.2:
                    z = 0
                base = len(vertices)
                bevel = rng.uniform(.002, .0054)
                for inset, level in [(0, z-.012), (0, z-bevel), (bevel, z)]:
                    vertices.extend(((x0+inset,y0+inset,level),(x1-inset,y0+inset,level),
                                     (x1-inset,y1-inset,level),(x0+inset,y1-inset,level)))
                material_index = rng.randrange(len(self.floors))
                for layer in range(2):
                    for i in range(4):
                        v = base + 4 * layer + i
                        u = base + 4 * layer + (i+1) % 4
                        faces.append((v, u, u+4, v+4))
                        material_ids.append(material_index)
                faces.append(tuple(range(base + 8, base + 12)))
                material_ids.append(material_index)
                x += width
            y += depth
        mesh = _mesh("Flagstone paving", vertices, faces, self.floors[0])
        for mat in self.floors[1:]:
            mesh.materials.append(mat)
        mesh.polygons.foreach_set("material_index", np.asarray(material_ids, dtype=np.int32))
        return self.put(mesh, (0,0,0))

    def colonnade(self):
        # Reuse the sample's buttressed piers, moulded arcade, voussoirs and
        # groin-vault webbing. The camera has a clear 11.4 m diameter cylinder.
        for y in range(-18, 19, 6):
            for side in (-1,1):
                x = side * 6.67
                self.source("Pier", (x,y,0), self.stone, (1.06,1.06,.405))
                for offset in (-.62, .62):
                    self.source("VaultShaft", (x,y+offset,4.92), self.dark, (.76,.76,1.21))
                self.box("Pier footing", (x,y,.179), (1.78,1.78,.358), self.dark, bevel=.021)
                self.box("Pier base bead", (x,y,.375), (1.72,1.72,.061), self.stone, bevel=.013)
                self.box("Arcade impost", (x,y,5.23), (1.46,1.46,.19), self.dark, bevel=.018)
                footing = self._turned("Sculpted pier foot", [
                    (.870,.39),(.871,.432),(.855,.452),(.81,.48),(.803,.521),
                    (.835,.548),(.815,.589),(.76,.606),(.735,.667),(.76,.698),(.731,.718)
                ],self.dark)
                self.put(footing,(x,y,0))
                colonnettes = self._turned("Engaged shafts", [
                    (.154,.628),(.154,.69),(.132,.71),(.125,.74),(.121,.808),(.104,.831),
                    (.104,4.55),(.119,4.565),(.142,4.63),(.137,4.656),(.17,4.749),(.184,4.82),
                    (.178,4.85),(.159,4.874),(.18,4.912),(.18,4.98)
                ], self.stone)
                for k in range(8):
                    a = PI*.25*k + PI*.125
                    self.put(colonnettes, (x+.61*math.cos(a),y+.61*math.sin(a),0))
                for s in (.75,4.73):
                    self.put(self._turned("Moulded belt", [
                        (.738,-.058),(.754,-.041),(.749,-.004),(.754,.015),(.74,.052)
                    ],self.dark),(x,y,s))
            self.source("VaultRib", (0,y,8.65), self.stone, (1.27,1,.90))
            self.source("VaultBoss", (0,y,14.80), self.brass, (.77,.77,.77))
        for i, y in enumerate(range(-15, 18, 6)):
            self.source("VaultBay_Shell", (0,y,8.57), self.ashlar, (1.26,1,.91))
            self.source("VaultBay_Ridge", (0,y,8.57), self.dark, (1.26,1,.91))
            for side in (-1,1):
                px = side * 6.67
                angle = PI if side < 0 else 0
                self.source(f"ArcadeBay_{i:02d}_Wall", (px,y,5.205), self.ashlar, angle=angle)
                self.source(f"ArcadeBay_{i:02d}_Trim", (px,y,5.205), self.stone, angle=angle)
                self.box("Aisle crown", (side * 8.9,y,8.76), (4.55,6.04,.36), self.dark)
                self.box("Triforium band", (px,y,8.72), (1.52,6.04,.25), self.stone, bevel=.026)
                # Alternate fine mouldings at the heads of the clerestory piers.
                for depth, radius in ((0,.058),(.095,.034),(.162,.053)):
                    path = [(0, u, z) for u,z in _arch(2.65+depth,5.20,3.15+depth)]
                    self.tube("Arcade archivolt", path, radius, self.dark, (px-side*.534,y,0))
                for a in (-1, 1):
                    path = [(side*6.58*math.cos(t), y+a*3*math.cos(t), 8.64+6.12*math.sin(t))
                            for t in np.linspace(0, PI/2, 20)]
                    self.tube("Diagonal vault rib", path, .109, self.stone, (0,0,0))

    def window(self, x, y, angle, variant, bottom=2.42, half=1.09, shoulder=2.45, rise=1.72):
        # Centre of a lantern opening on the room-facing plane, facing local -Y.
        def at(dx, depth, dz):
            return (x+dx*math.cos(angle)-depth*math.sin(angle),
                    y+dx*math.sin(angle)+depth*math.cos(angle), bottom+dz)
        self.pane("Leadlight", at(0,0,0), angle, half, shoulder, rise, self.glass[variant%3])
        self.shrine_arch(at(0,-.028,0), angle, half, shoulder, rise, True)
        self.box("Splayed sill", at(0,-.073,-.09), (2*half+.53,.42,.18), self.stone, angle, .024)
        for side in (-1,1):
            dx = side * half * .49
            self.box("Mullion", at(dx,-.046,shoulder/2), (.067,.125,shoulder), self.dark, angle, .008)
            line = [(dx+u,-.045,z) for u,z in _arch(half*.5,shoulder,half*.87)]
            self.tube("Tracery", line, .037, self.dark, at(0,0,0), angle)
        self.box("Central lancet", at(0,-.047,shoulder/2), (.071,.156,shoulder), self.stone, angle, .009)
        for i in (1,2,3):
            self.box("Leaded tie", at(0,-.042,shoulder*i/4), (2*half,.048,.019), self.iron, angle)
        rose = [(half*.25*math.cos(t),-.061,shoulder+rise*.61+half*.25*math.sin(t))
                for t in np.linspace(0,2*PI,34)]
        self.tube("Quatrefoil oculus", rose, .035, self.dark, at(0,0,0), angle)

    def moon(self, x, y, angle):
        # A high, narrow cool source grazes the reveal. Its falloff ends
        # in the side aisle before reaching the actor or the moving camera.
        direction = Vector((math.sin(angle), -math.cos(angle), -.7)).normalized()
        data = bpy.data.lights.new("Orbit · Clerestory bounce", "AREA")
        data.energy = 29
        data.shape = "RECTANGLE"
        data.size, data.size_y = 1.47, 2.65
        data.color = (.235, .456, 1)
        data.use_custom_distance = True
        data.cutoff_distance = 5.6
        light = self.put(data, (x+.36*direction.x, y+.36*direction.y, 4.3))
        light.rotation_euler = direction.to_track_quat("-Z", "Y").to_euler()
        self.lamps.append(light)

    def walls(self):
        for side in (-1,1):
            x = 10.96 * side
            angle = -PI/2 * side
            wall_x = 11.25 * side
            self.box("Aisle ashlar", (wall_x,0,5.45), (.44,39,11.4), self.ashlar)
            for z, thick, depth in ((.18,.36,.48),(.49,.084,.35),(1.4,.125,.24),(7.2,.28,.3)):
                self.box("Wall stringcourse", (wall_x-side*.215,0,z), (depth,39,thick), self.dark, bevel=.013)
            for i,y in enumerate(range(-15,18,6)):
                self.window(x,y,angle,i+(side>0),bottom=2.58,half=.883,shoulder=2.28,rise=1.69)
                if y in (-9,3,9):
                    self.moon(x,y,angle)
                self.source("WallShaft",(side*10.69,y-3,-.04),self.stone,(1.18,1.18,1.075))
                for offset in (-1.97,1.97):
                    spot=(x-side*.097,y+offset,.56)
                    self.pane("Blind arcade",spot,angle,.47,2.17,1.12,self.dark)
                    self.shrine_arch(spot,angle,.47,2.17,1.12)
            for segment in range(-15,18,6):
                for h in (8.4,8.57):
                    self.box("Gothic cornice", (side*10.86,segment,h), (.47,6,.105), self.stone, bevel=.014)
        for side in (-1,1):
            wall_y = 18.4*side
            angle = 0 if side == 1 else PI
            self.box("West end" if side == -1 else "Apse", (0,wall_y,7.45), (22.48,.58,15.3), self.ashlar)
            for i,x in enumerate((-8.4,-4.12,0,4.12,8.4)):
                bottom=5.2 if x==0 else 2.73
                self.window(x,17.98*side,angle,i+1,bottom,1.34,3.85,2.6)
            self.shrine_arch((0,side*17.75,0),angle,1.91,2.53,2.13,True)
            self.source("Doors_Leaves",(0,17.93*side,0),self.wood,(1.086,.92,.654),angle)
            self.source("Doors_Iron",(0,17.79*side,0),self.iron,(1.086,.92,.654),angle)
            for x in (-6.67,-2.35,2.35,6.67):
                self.source("WallShaft", (x,17.71*side,0), self.stone, (1.14,1.14,1.15))

    def _turned(self, name, profile, material):
        if name not in self.templates:
            self.templates[name] = _profile_mesh(name,profile,material)
        return self.templates[name]

    def candle(self, x, y, base, height, width=.033):
        stem = self._turned("Wax taper", [(1,0),(1,.96),(.98,.99),(.90,1),(.28,.975)], self.wax)
        self.put(stem,(x,y,base),(width,width,height))
        z = base + height
        fire = self._turned("Votive flame", [(.001,0),(.009,.007),(.011,.018),(.008,.032),(.003,.053),(.0008,.061)],self.flame)
        scale = self.random.uniform(.78,1.19)
        self.put(fire,(x,y,z),(scale,scale,scale))
        core = self._turned("Wick", [(.002,0),(.005,.006),(.003,.026)],self.wick)
        self.put(core,(x,y,z+.002))
        foot = self._turned("Brass saucer", [(.026,0),(.056,.009),(.058,.014),(.042,.017),(.038,.024)],self.brass)
        self.put(foot,(x,y,base-.01),(width/.033,width/.033,1))

    def vigils(self, x, y, count, base, angle=0, energy=42):
        # Local pools come from one soft source per group. The tiny emissive
        # tapers are visible to glossy rays, without a separate MIS sample each.
        for i in range(count):
            dx=(i-(count-1)/2)*.15+self.random.uniform(-.012,.012)
            dy=self.random.uniform(-.118,.118)
            height=self.random.uniform(.112,.289) + .205*(1-abs(dx)/(.151*count*.5))
            self.candle(x+dx*math.cos(angle)-dy*math.sin(angle),
                        y+dy*math.cos(angle)+dx*math.sin(angle),
                        base,height,self.random.uniform(.024,.041))
        if energy:
            self.lamp("Votive pool",(x+.39*math.sin(angle),y-.39*math.cos(angle),base+.426),
                      energy,.356,(1,.456,.18))

    def altar(self):
        self.source("AltarSteps",(0,12.94,0),self.dark,(1.04,.834,.785))
        altar_z=.9*.785
        for key,mat in (("Body",self.stone),("Frontal",self.brocade),("Linen",self.linen)):
            self.source("Altar_"+key, (0,12.28,altar_z),mat)
        tabletop=altar_z+.915
        self.source("Cross",(0,12.35,tabletop),self.brass,(1.23,1.23,1.23))
        for side in (-1,1):
            self.vigils(1.385*side,12.09,8,tabletop,energy=49)
            self.source("Candlestick",(2.81*side,12.55,altar_z),self.brass)
            self.candle(2.81*side,12.55,altar_z+1.22,.665,.071)
            self.source("AltarRail",(3.72*side,10.248,0),self.wood,(.945,1,.81))
            self.box("Reredos lower", (3.69*side,15.1,1.28),(2.95,.55,2.56), self.wood, bevel=.034)
            self.box("Reredos overhang", (3.69*side,15.1,2.6),(3.0,.67,.153), self.dark, bevel=.012)
            self.vigils(3.69*side,14.991,10,2.69,energy=21)
            for j in range(4):
                x=side*(2.76+.62*j)
                self.shrine_arch((x,14.77,1.03),0,.203,.75,.478)
            self.shrine_arch((3.72*side,15.02,2.7),0,1.34,2.14,1.85,True)
            self.pane("Reredos velvet",(3.72*side,15.04,2.7),0,1.34,2.14,1.85,self.brocade)
        self.box("Brass altar edge",(0,11.56,altar_z+.841),(4.565,.046,.041),self.brass,bevel=.008)
        for side in (-1,1):
            for i,y in enumerate((-9,-3,3,9)):
                x=8.55*side
                self.box("Votive plinth",(x,y,.52),(.774,2.01,1.04),self.wood,bevel=.026)
                self.box("Sanctuary slab",(x,y,1.08),(.91,2.185,.116),self.dark,bevel=.022)
                for z in (.126,.947):
                    self.box("Oak rail",(x,y,z),(.83,2.06,.081),self.wood,bevel=.015)
                self.vigils(x,y,self.random.choice((6,7,8)),1.139,-side*PI/2,energy=35 if i%2 else 39)
                self.source("AltarRail",(6.45*side,y,0),self.wood,(.883,.944,.764),PI/2)
                if i%2==0:
                    self.source("Candlestick",(6.31*side,y+.94,0),self.brass)
                    self.candle(6.31*side,y+.94,1.218,.521,.062)
                    self.lamp("Choir candle",(6.31*side,y+.94,1.82),19,.114,(1,.372,.085))
            for j in range(6):
                self.source("Pew",(side*3.54,-9.4-j*1.29,0),self.wood,(1,1,.91),0)
                if j in (0,3):
                    self.vigils(side*3.54,-9.4-j*1.29,5,1.16,energy=22 if j==0 else 0)
        self.vigils(0,-17.05,7,1.01,energy=48)
        self.box("Narthex votive table",(0,-17.05,.51),(2.25,.8,1.02),self.wood,bevel=.037)


def build_cathedral():
    """Create and return a separate, static collection for the whole orbit."""
    name = "Real Scene · Cathedral orbit"
    if bpy.data.collections.get(name):
        raise RuntimeError("The cathedral is already present in this scene")
    collection = bpy.data.collections.new(name)
    bpy.context.scene.collection.children.link(collection)
    stage = Sanctuary(collection)
    stage.floor()
    stage.colonnade()
    stage.walls()
    stage.altar()
    collection["source"] = "ASStore26/RealVolumetric/Samples/Cathedral"
    collection["altar_y"] = 12.28
    collection["clear_radius"] = 5.3
    collection["architectural_lights"] = len(stage.lamps)
    return collection
