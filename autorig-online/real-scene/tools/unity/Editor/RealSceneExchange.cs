// Copy the unity folder into Assets/RealSceneBridge. Export the resulting meshes
// back through Tools > Real Scene. The file stores no filesystem or network URLs.
#if UNITY_EDITOR
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using UnityEditor;
using UnityEditor.SceneManagement;
using UnityEngine;
using UnityEngine.Rendering;
using UnityEngine.SceneManagement;
using Object = UnityEngine.Object;

namespace RealScene.Editor
{
    public static class RealSceneExchange
    {
        [Serializable] class SceneData
        {
            public string format = "RealScene/1", name;
            public List<Surface> materials = new List<Surface>();
            public List<Photo> images = new List<Photo>();
            public List<Part> meshes = new List<Part>();
            public List<Baked> lightmaps = new List<Baked>();
            public List<Lamp> lights = new List<Lamp>();
        }
        [Serializable] class Surface
        {
            public string name;
            public float[] @base, emission, repeat, offset;
            public float metal, rough, opacity, cut;
            public bool twoSided;
            public int albedo = -1, normal = -1, metallic = -1, roughness = -1, occlusion = -1, glow = -1;
        }
        [Serializable] class Photo { public string name, data; }
        [Serializable] class Part
        {
            public string name, position, normal, uv, uv2;
            public int lightmap = -1;
            public List<Subset> groups = new List<Subset>();
        }
        [Serializable] class Subset { public int start, count, material; }
        [Serializable] class Baked { public int size; public float range, intensity; public string rgbm; }
        [Serializable] class Lamp
        {
            public string kind;
            public float[] rgb, position, direction, ground;
            public float distance, decay, outer, inner;
        }

        static float[] RGB(Color c) => new[] { c.r, c.g, c.b };
        static Color ReadColor(float[] a, float alpha = 1) => new Color(a[0], a[1], a[2], alpha);
        static float[] XYZ(Vector3 v) => new[] { -v.x, v.y, v.z };
        static Vector3 ReadPoint(float[] p) => new Vector3(-p[0], p[1], p[2]);

        static float[] Decode(string data)
        {
            var bytes = Convert.FromBase64String(data);
            if (bytes.Length % 4 != 0) throw new InvalidDataException("Corrupt Float32 data.");
            var values = new float[bytes.Length / 4];
            Buffer.BlockCopy(bytes, 0, values, 0, bytes.Length);
            return values;
        }

        static string Encode(float[] data)
        {
            byte[] bytes = new byte[data.Length * 4];
            Buffer.BlockCopy(data, 0, bytes, 0, bytes.Length);
            return Convert.ToBase64String(bytes);
        }

        static Vector3[] ReadVectors(string data)
        {
            var raw = Decode(data);
            var result = new Vector3[raw.Length / 3];
            for (int i = 0; i < result.Length; i++)
                result[i] = new Vector3(-raw[i * 3], raw[i * 3 + 1], raw[i * 3 + 2]);
            return result;
        }

        static Vector2[] ReadUV(string data)
        {
            var raw = Decode(data);
            var result = new Vector2[raw.Length / 2];
            for (int i = 0; i < result.Length; i++) result[i] = new Vector2(raw[2 * i], raw[2 * i + 1]);
            return result;
        }

        static Texture2D ImportPNG(byte[] bytes, string path, bool srgb, bool normal = false)
        {
            File.WriteAllBytes(path, bytes);
            AssetDatabase.ImportAsset(path);
            var importer = (TextureImporter)AssetImporter.GetAtPath(path);
            importer.sRGBTexture = srgb;
            importer.textureType = normal ? TextureImporterType.NormalMap : TextureImporterType.Default;
            importer.maxTextureSize = 8192;
            importer.textureCompression = TextureImporterCompression.Uncompressed;
            importer.SaveAndReimport();
            return AssetDatabase.LoadAssetAtPath<Texture2D>(path);
        }

        static Texture2D LoadPhoto(SceneData doc, int id, bool srgb)
        {
            if (id < 0) return null;
            var image = new Texture2D(2, 2, TextureFormat.RGBA32, false, !srgb);
            if (!image.LoadImage(Convert.FromBase64String(doc.images[id].data)))
                throw new InvalidDataException("Unreadable PNG.");
            return image;
        }

        static Material ImportMaterial(SceneData doc, Surface source, string dir, int index,
                                       Dictionary<string, Texture2D> loaded)
        {
            var shader = Shader.Find("Universal Render Pipeline/Lit");
            if (!shader) throw new InvalidOperationException("Install URP and enable its Lit shader first.");
            var m = new Material(shader) { name = source.name };
            m.SetColor("_BaseColor", ReadColor(source.@base, source.opacity).gamma);
            m.SetFloat("_Metallic", source.metal);
            m.SetFloat("_Smoothness", 1 - source.rough);
            m.SetFloat("_Cull", source.twoSided ? 0 : 2);
            m.SetTextureScale("_BaseMap", new Vector2(source.repeat[0], source.repeat[1]));
            m.SetTextureOffset("_BaseMap", new Vector2(source.offset[0], source.offset[1]));
            void Slot(string field, int id, bool color = false, bool normal = false)
            {
                if (id < 0) return;
                string key = id + (color ? "_srgb" : normal ? "_normal" : "_linear");
                if (!loaded.TryGetValue(key, out var image))
                {
                    image = ImportPNG(Convert.FromBase64String(doc.images[id].data), dir + "/Map_" + key + ".png", color, normal);
                    loaded.Add(key, image);
                }
                m.SetTexture(field, image);
            }
            Slot("_BaseMap", source.albedo, true);
            Slot("_BumpMap", source.normal, false, true);
            Slot("_EmissionMap", source.glow, true);
            if (source.normal >= 0) m.EnableKeyword("_NORMALMAP");
            if (source.occlusion >= 0)
            {
                var ao = LoadPhoto(doc, source.occlusion, false);
                var pixels = ao.GetPixels32();
                for (int i = 0; i < pixels.Length; i++) pixels[i].g = pixels[i].r;
                ao.SetPixels32(pixels);
                ao.Apply();
                m.SetTexture("_OcclusionMap", ImportPNG(ao.EncodeToPNG(), dir + "/Occlusion_" + index + ".png", false));
                Object.DestroyImmediate(ao);
                m.EnableKeyword("_OCCLUSIONMAP");
            }
            if (source.metallic >= 0 || source.roughness >= 0)
            {
                var metal = LoadPhoto(doc, source.metallic, false);
                var rough = LoadPhoto(doc, source.roughness, false);
                int w = Math.Max(metal ? metal.width : 1, rough ? rough.width : 1);
                int h = Math.Max(metal ? metal.height : 1, rough ? rough.height : 1);
                var merged = new Texture2D(w, h, TextureFormat.RGBA32, false, true);
                var pixels = new Color32[w * h];
                for (int y = 0; y < h; y++)
                for (int x = 0; x < w; x++)
                {
                    float u = (x + .5f) / w, v = (y + .5f) / h;
                    float red = source.metal * (metal ? metal.GetPixelBilinear(u, v).b : 1);
                    float alpha = 1 - source.rough * (rough ? rough.GetPixelBilinear(u, v).g : 1);
                    pixels[y * w + x] = new Color(red, 0, 0, alpha);
                }
                merged.SetPixels32(pixels);
                merged.Apply();
                m.SetTexture("_MetallicGlossMap", ImportPNG(merged.EncodeToPNG(), dir + "/MetalSmooth_" + index + ".png", false));
                m.SetFloat("_Smoothness", 1);
                m.SetFloat("_Metallic", 1);
                m.EnableKeyword("_METALLICSPECGLOSSMAP");
                foreach (var temp in new[] { merged, metal, rough }) if (temp) Object.DestroyImmediate(temp);
            }
            var emission = ReadColor(source.emission);
            m.SetColor("_EmissionColor", emission);
            if (emission.maxColorComponent > 0) m.EnableKeyword("_EMISSION");
            if (source.cut > 0)
            {
                m.SetFloat("_AlphaClip", 1);
                m.SetFloat("_Cutoff", source.cut);
                m.EnableKeyword("_ALPHATEST_ON");
                m.SetOverrideTag("RenderType", "TransparentCutout");
                m.renderQueue = (int)RenderQueue.AlphaTest;
            }
            else if (source.opacity < 1)
            {
                m.SetFloat("_Surface", 1);
                m.SetFloat("_SrcBlend", (int)BlendMode.SrcAlpha);
                m.SetFloat("_DstBlend", (int)BlendMode.OneMinusSrcAlpha);
                m.SetFloat("_ZWrite", 0);
                m.EnableKeyword("_SURFACE_TYPE_TRANSPARENT");
                m.renderQueue = (int)RenderQueue.Transparent;
            }
            AssetDatabase.CreateAsset(m, dir + "/Material_" + index + ".mat");
            return m;
        }

        static LightmapData ImportMap(Baked map, string path)
        {
            byte[] packed = Convert.FromBase64String(map.rgbm);
            if (map.size <= 0 || map.size > 8192 || packed.Length != map.size * map.size * 4)
                throw new InvalidDataException("Atlas dimensions do not match.");
            var tex = new Texture2D(map.size, map.size, TextureFormat.RGBAHalf, false, true);
            var pixels = new Color[map.size * map.size];
            for (int i = 0; i < pixels.Length; i++)
            {
                int k = i * 4;
                // Three applies 1/pi in Lambert BRDF. Unity Lit consumes diffuse radiance.
                float factor = map.intensity * map.range * packed[k + 3] / (255f * 255f * Mathf.PI);
                pixels[i] = new Color(packed[k] * factor, packed[k + 1] * factor, packed[k + 2] * factor);
            }
            tex.SetPixels(pixels);
            tex.Apply();
            File.WriteAllBytes(path, tex.EncodeToEXR(Texture2D.EXRFlags.CompressZIP));
            Object.DestroyImmediate(tex);
            AssetDatabase.ImportAsset(path);
            var importer = (TextureImporter)AssetImporter.GetAtPath(path);
            importer.textureType = TextureImporterType.Lightmap;
            importer.sRGBTexture = false;
            importer.maxTextureSize = 8192;
            importer.textureCompression = TextureImporterCompression.Uncompressed;
            importer.mipmapEnabled = false;
            importer.wrapMode = TextureWrapMode.Clamp;
            importer.SaveAndReimport();
            return new LightmapData { lightmapColor = AssetDatabase.LoadAssetAtPath<Texture2D>(path) };
        }

        [MenuItem("Tools/Real Scene/Import static scene")]
        static void Import()
        {
            string path = EditorUtility.OpenFilePanel("Import Real Scene", "", "json");
            if (string.IsNullOrEmpty(path)) return;
            ImportFile(path);
        }

        static Texture2D ReadTexture(Texture texture, bool hdr = false, bool srgb = false)
        {
            var format = hdr ? RenderTextureFormat.ARGBHalf : RenderTextureFormat.ARGB32;
            var target = RenderTexture.GetTemporary(texture.width, texture.height, 0, format,
                srgb ? RenderTextureReadWrite.sRGB : RenderTextureReadWrite.Linear);
            var previous = RenderTexture.active;
            try
            {
                Graphics.Blit(texture, target);
                RenderTexture.active = target;
                var copy = new Texture2D(texture.width, texture.height,
                    hdr ? TextureFormat.RGBAHalf : TextureFormat.RGBA32, false, !srgb);
                copy.ReadPixels(new Rect(0, 0, texture.width, texture.height), 0, 0);
                copy.Apply();
                return copy;
            }
            finally
            {
                RenderTexture.active = previous;
                RenderTexture.ReleaseTemporary(target);
            }
        }

        static Baked ExportMap(Texture2D source)
        {
            if (!source || source.width != source.height)
                throw new InvalidDataException("The lightmap must be a square Texture2D.");
            var image = ReadTexture(source, true);
            Color[] colors = image.GetPixels();
            Object.DestroyImmediate(image);
            var rgba = new byte[colors.Length * 4];
            const float range = 32;
            bool gamma = QualitySettings.activeColorSpace == ColorSpace.Gamma;
            for (int i = 0; i < colors.Length; i++)
            {
                // The editor captures the full HDR colour atlas. Supplying
                // directionality maps separately would require a directional shader.
                Color c = (gamma ? colors[i].linear : colors[i]) * Mathf.PI;
                int multiplier = Mathf.Clamp(Mathf.CeilToInt(c.maxColorComponent * 255 / range), 1, 255);
                float scale = 255f * 255f / (multiplier * range);
                int dst = i * 4;
                rgba[dst] = (byte)Mathf.Clamp(Mathf.RoundToInt(c.r * scale), 0, 255);
                rgba[dst + 1] = (byte)Mathf.Clamp(Mathf.RoundToInt(c.g * scale), 0, 255);
                rgba[dst + 2] = (byte)Mathf.Clamp(Mathf.RoundToInt(c.b * scale), 0, 255);
                rgba[dst + 3] = (byte)multiplier;
            }
            return new Baked { size = source.width, range = range, intensity = 1, rgbm = Convert.ToBase64String(rgba) };
        }

        static int ExportMapSlot(SceneData doc, Dictionary<string, int> cache, Texture tex, string kind, float smoothness = 1)
        {
            if (!tex || tex.dimension != TextureDimension.Tex2D) return -1;
            string key = tex.GetHashCode() + "/" + kind + "/" + smoothness;
            if (cache.TryGetValue(key, out int id)) return id;
            var image = ReadTexture(tex, false, kind == "color");
            try
            {
                if (kind == "normal" || kind == "ao" || kind == "metal")
                {
                    var rgba = image.GetPixels32();
                    for (int i = 0; i < rgba.Length; i++)
                    {
                        Color c = rgba[i];
                        if (kind == "metal") c = new Color(1, 1 - c.a * smoothness, c.r, 1);
                        else if (kind == "ao") c = new Color(c.g, c.g, c.g, 1);
                        else
                        {
                            float x = c.r * c.a * 2 - 1, y = c.g * 2 - 1;
                            float z = Mathf.Sqrt(Mathf.Max(0, 1 - x*x - y*y));
                            c = new Color(.5f * (x + 1), .5f * (y + 1), .5f * (z + 1), 1);
                        }
                        rgba[i] = c;
                    }
                    image.SetPixels32(rgba);
                    image.Apply();
                }
                id = doc.images.Count;
                doc.images.Add(new Photo { name = tex.name, data = Convert.ToBase64String(image.EncodeToPNG()) });
                cache[key] = id;
                return id;
            }
            finally { Object.DestroyImmediate(image); }
        }

        static Surface ExportMaterial(SceneData doc, Dictionary<string, int> cache, Material m)
        {
            Color tint = m.HasProperty("_BaseColor") ? m.GetColor("_BaseColor") : m.HasProperty("_Color") ? m.color : Color.white;
            Texture Slot(string key) => m.HasProperty(key) ? m.GetTexture(key) : null;
            float Read(string key, float fallback) => m.HasProperty(key) ? m.GetFloat(key) : fallback;
            string albedo = m.HasProperty("_BaseMap") ? "_BaseMap" : "_MainTex";
            var scale = m.HasProperty(albedo) ? m.GetTextureScale(albedo) : Vector2.one;
            var offset = m.HasProperty(albedo) ? m.GetTextureOffset(albedo) : Vector2.zero;
            float smoothness = Read("_Smoothness", Read("_Glossiness", .5f));
            int pbr = ExportMapSlot(doc, cache, Slot("_MetallicGlossMap"), "metal", smoothness);
            return new Surface
            {
                name = m.name, @base = RGB(tint.linear), opacity = tint.a,
                emission = RGB(m.HasProperty("_EmissionColor") ? m.GetColor("_EmissionColor") : Color.black),
                twoSided = Read("_Cull", 2) == 0, cut = Read("_AlphaClip", 0) > 0 ? Read("_Cutoff", .5f) : 0,
                metal = pbr >= 0 ? 1 : Read("_Metallic", 0), rough = pbr >= 0 ? 1 : 1 - smoothness,
                albedo = ExportMapSlot(doc, cache, Slot(albedo), "color"),
                normal = ExportMapSlot(doc, cache, Slot("_BumpMap"), "normal"),
                metallic = pbr, roughness = pbr,
                occlusion = ExportMapSlot(doc, cache, Slot("_OcclusionMap"), "ao"),
                glow = ExportMapSlot(doc, cache, Slot("_EmissionMap"), "color"),
                repeat = new[] { scale.x, scale.y }, offset = new[] { offset.x, offset.y }
            };
        }

        static Part ExportMesh(MeshRenderer renderer, Mesh mesh, Func<Material, int> materialId, int lightmap)
        {
            var part = new Part { name = renderer.name, lightmap = lightmap };
            var materials = renderer.sharedMaterials;
            var corners = new List<int>();
            bool reverse = renderer.localToWorldMatrix.determinant > 0;
            for (int sub = 0; sub < mesh.subMeshCount; sub++)
            {
                if (mesh.GetTopology(sub) != MeshTopology.Triangles) continue;
                var material = materials[Math.Min(sub, materials.Length - 1)];
                if (!material) continue;
                int[] indices = mesh.GetTriangles(sub);
                if (indices.Length == 0) continue;
                int start = corners.Count;
                for (int j = 0; j < indices.Length; j += 3)
                {
                    corners.Add(indices[j]);
                    corners.Add(indices[j + (reverse ? 2 : 1)]);
                    corners.Add(indices[j + (reverse ? 1 : 2)]);
                }
                part.groups.Add(new Subset { start = start, count = indices.Length, material = materialId(material) });
            }
            if (corners.Count == 0) return null;
            var position = new float[corners.Count * 3];
            var normal = new float[corners.Count * 3];
            var uv = new float[corners.Count * 2];
            var uv2 = new float[corners.Count * 2];
            var p = mesh.vertices;
            var n = mesh.normals;
            var first = mesh.uv;
            var second = mesh.uv2;
            var matrix = renderer.localToWorldMatrix;
            var normalMatrix = matrix.inverse.transpose;
            var st = renderer.lightmapScaleOffset;
            for (int i = 0; i < corners.Count; i++)
            {
                int j = corners[i];
                Vector3 point = matrix.MultiplyPoint3x4(p[j]);
                position[3 * i] = -point.x;
                position[3 * i + 1] = point.y;
                position[3 * i + 2] = point.z;
                if (n.Length != 0)
                {
                    Vector3 direction = normalMatrix.MultiplyVector(n[j]).normalized;
                    normal[3*i] = -direction.x;
                    normal[3*i+1] = direction.y;
                    normal[3*i+2] = direction.z;
                }
                if (first.Length != 0)
                {
                    uv[2*i] = first[j].x;
                    uv[2*i+1] = first[j].y;
                }
                if (second.Length != 0 || lightmap >= 0)
                {
                    var raw = second.Length != 0 ? second[j] : first.Length != 0 ? first[j] : Vector2.zero;
                    uv2[2*i] = lightmap < 0 ? raw.x : raw.x * st.x + st.z;
                    uv2[2*i+1] = lightmap < 0 ? raw.y : raw.y * st.y + st.w;
                }
            }
            part.position = Encode(position);
            part.normal = n.Length == 0 ? "" : Encode(normal);
            part.uv = first.Length == 0 ? "" : Encode(uv);
            part.uv2 = second.Length == 0 && lightmap < 0 ? "" : Encode(uv2);
            return part;
        }

        [MenuItem("Tools/Real Scene/Export selected static scene")]
        static void ExportSelected()
        {
            var roots = Selection.gameObjects;
            if (roots.Length == 0)
            {
                EditorUtility.DisplayDialog("Real Scene", "Select one or more scene roots to export.", "OK");
                return;
            }
            string path = EditorUtility.SaveFilePanel("Export to Real Scene", "", roots[0].name + ".realscene", "json");
            if (string.IsNullOrEmpty(path)) return;
            ExportFile(roots, path);
        }

        public static void ExportFile(GameObject[] roots, string path)
        {
            var doc = new SceneData { name = roots[0].name };
            var images = new Dictionary<string, int>();
            var materials = new Dictionary<Material, int>();
            var mapIds = new Dictionary<int, int>();
            int MaterialId(Material m)
            {
                if (materials.TryGetValue(m, out int index)) return index;
                index = doc.materials.Count;
                doc.materials.Add(ExportMaterial(doc, images, m));
                materials.Add(m, index);
                return index;
            }
            var maps = LightmapSettings.lightmaps;
            foreach (var renderer in roots.SelectMany(r => r.GetComponentsInChildren<MeshRenderer>()).Distinct())
            {
                var filter = renderer.GetComponent<MeshFilter>();
                if (!renderer.enabled || !filter || !filter.sharedMesh || renderer.sharedMaterials.Length == 0) continue;
                int sourceId = renderer.lightmapIndex;
                int map = -1;
                if (sourceId >= 0 && sourceId < maps.Length && maps[sourceId]?.lightmapColor)
                {
                    if (!mapIds.TryGetValue(sourceId, out map))
                    {
                        map = doc.lightmaps.Count;
                        doc.lightmaps.Add(ExportMap(maps[sourceId].lightmapColor));
                        mapIds.Add(sourceId, map);
                    }
                }
                var part = ExportMesh(renderer, filter.sharedMesh, MaterialId, map);
                if (part != null) doc.meshes.Add(part);
            }
            foreach (var light in roots.SelectMany(r => r.GetComponentsInChildren<Light>()).Distinct())
            {
                if (!light.enabled || light.lightmapBakeType == LightmapBakeType.Baked) continue;
                string kind = light.type == LightType.Directional ? "directional" :
                    light.type == LightType.Point ? "point" : light.type == LightType.Spot ? "spot" : "";
                if (kind == "") continue;
                doc.lights.Add(new Lamp
                {
                    kind = kind, position = XYZ(light.transform.position), direction = XYZ(-light.transform.forward),
                    rgb = RGB(light.color.linear * light.intensity), distance = light.range, decay = 2,
                    outer = Mathf.Cos(light.spotAngle * .5f * Mathf.Deg2Rad),
                    inner = Mathf.Cos(light.innerSpotAngle * .5f * Mathf.Deg2Rad)
                });
            }
            if (doc.meshes.Count == 0) throw new InvalidOperationException("No active MeshRenderer found in the selection.");
            File.WriteAllText(path, JsonUtility.ToJson(doc));
        }

        public static GameObject ImportFile(string path)
        {
            var doc = JsonUtility.FromJson<SceneData>(File.ReadAllText(path));
            if (doc == null || doc.format != "RealScene/1" || doc.meshes.Count == 0)
                throw new InvalidDataException("Choose a RealScene/1 exchange file.");
            string folder = AssetDatabase.GenerateUniqueAssetPath("Assets/RealScene");
            AssetDatabase.CreateFolder("Assets", Path.GetFileName(folder));
            var root = new GameObject(doc.name);
            var previous = LightmapSettings.lightmaps;
            try
            {
                var loaded = new Dictionary<string, Texture2D>();
                var mats = doc.materials.Select((material, i) => ImportMaterial(doc, material, folder, i, loaded)).ToArray();
                var maps = doc.lightmaps.Select((lm, i) => ImportMap(lm, folder + "/Lightmap_" + i + ".exr")).ToArray();
                LightmapSettings.lightmaps = previous.Concat(maps).ToArray();
                var bindings = new List<RealSceneLightmaps.Binding>();
                int meshId = 0;
                foreach (var part in doc.meshes)
                {
                    var g = new GameObject(part.name);
                    g.transform.SetParent(root.transform, false);
                    var mesh = new Mesh { name = part.name, indexFormat = IndexFormat.UInt32, vertices = ReadVectors(part.position) };
                    if (!string.IsNullOrEmpty(part.normal)) mesh.normals = ReadVectors(part.normal);
                    if (!string.IsNullOrEmpty(part.uv)) mesh.uv = ReadUV(part.uv);
                    if (!string.IsNullOrEmpty(part.uv2)) mesh.uv2 = ReadUV(part.uv2);
                    mesh.subMeshCount = part.groups.Count;
                    for (int j = 0; j < part.groups.Count; j++)
                    {
                        var group = part.groups[j];
                        if (group.start < 0 || group.count > mesh.vertexCount - group.start || group.count % 3 != 0)
                            throw new InvalidDataException("Invalid triangle group.");
                        // Reflect X and reverse winding when crossing handedness.
                        int[] indices = new int[group.count];
                        for (int k = 0; k < group.count; k += 3)
                        {
                            indices[k] = k + group.start;
                            indices[k + 1] = k + group.start + 2;
                            indices[k + 2] = k + group.start + 1;
                        }
                        mesh.SetTriangles(indices, j);
                    }
                    if (mesh.normals.Length == 0) mesh.RecalculateNormals();
                    if (mesh.uv.Length != 0) mesh.RecalculateTangents();
                    mesh.RecalculateBounds();
                    AssetDatabase.CreateAsset(mesh, folder + "/Mesh_" + meshId++ + ".asset");
                    g.AddComponent<MeshFilter>().sharedMesh = mesh;
                    var renderer = g.AddComponent<MeshRenderer>();
                    renderer.sharedMaterials = part.groups.Select(group => mats[group.material]).ToArray();
                    if (part.lightmap >= 0)
                    {
                        GameObjectUtility.SetStaticEditorFlags(g, StaticEditorFlags.ContributeGI);
                        renderer.receiveGI = ReceiveGI.Lightmaps;
                        renderer.lightmapIndex = part.lightmap + previous.Length;
                        renderer.lightmapScaleOffset = new Vector4(1, 1, 0, 0);
                        bindings.Add(new RealSceneLightmaps.Binding { target = renderer, atlas = maps[part.lightmap].lightmapColor });
                    }
                }
                if (bindings.Count > 0) root.AddComponent<RealSceneLightmaps>().SetBindings(bindings.ToArray());
                foreach (var item in doc.lights)
                {
                    if (item.kind != "directional" && item.kind != "point" && item.kind != "spot") continue;
                    var g = new GameObject("Real Scene " + item.kind);
                    g.transform.SetParent(root.transform, false);
                    g.transform.position = ReadPoint(item.position);
                    if (item.kind != "point") g.transform.forward = -ReadPoint(item.direction);
                    var light = g.AddComponent<Light>();
                    light.type = item.kind == "directional" ? LightType.Directional : item.kind == "spot" ? LightType.Spot : LightType.Point;
                    var rgb = ReadColor(item.rgb);
                    light.intensity = Mathf.Max(.000001f, rgb.maxColorComponent);
                    light.color = (rgb / light.intensity).gamma;
                    if (item.distance > 0) light.range = item.distance;
                    if (item.kind == "spot")
                    {
                        light.spotAngle = Mathf.Acos(item.outer) * 2 * Mathf.Rad2Deg;
                        light.innerSpotAngle = Mathf.Acos(item.inner) * 2 * Mathf.Rad2Deg;
                    }
                }
                AssetDatabase.SaveAssets();
                EditorSceneManager.MarkSceneDirty(root.scene);
                Selection.activeGameObject = root;
                Undo.RegisterCreatedObjectUndo(root, "Import Real Scene");
                return root;
            }
            catch
            {
                LightmapSettings.lightmaps = previous;
                Object.DestroyImmediate(root);
                AssetDatabase.DeleteAsset(folder);
                throw;
            }
        }
    }
}
#endif
