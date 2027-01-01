using System;
using System.Collections.Generic;
using UnityEngine;
using UnityEngine.SceneManagement;

namespace RealScene
{
    // Unity stores baked renderer indices in its LightingDataAsset. An imported
    // atlas has no Unity bake job, so keep the renderer-to-texture bindings too.
    [ExecuteAlways, DisallowMultipleComponent]
    public sealed class RealSceneLightmaps : MonoBehaviour
    {
        [Serializable]
        public struct Binding
        {
            public MeshRenderer target;
            public Texture2D atlas;
        }

        [SerializeField] Binding[] surfaces = Array.Empty<Binding>();

        public void SetBindings(Binding[] values)
        {
            surfaces = values;
            Restore();
        }

        void OnEnable()
        {
            SceneManager.sceneLoaded += OnSceneLoaded;
            Restore();
        }

        void OnDisable() => SceneManager.sceneLoaded -= OnSceneLoaded;
        void OnSceneLoaded(Scene scene, LoadSceneMode mode) => Restore();
        void Start() => Restore();

        public void Restore()
        {
            if (surfaces == null || surfaces.Length == 0) return;
            var maps = new List<LightmapData>(LightmapSettings.lightmaps);
            var byTexture = new Dictionary<Texture2D, int>();
            for (int i = 0; i < maps.Count; i++)
                if (maps[i]?.lightmapColor) byTexture[maps[i].lightmapColor] = i;
            int originalCount = maps.Count;
            foreach (var binding in surfaces)
            {
                if (!binding.target || !binding.atlas || byTexture.ContainsKey(binding.atlas)) continue;
                byTexture.Add(binding.atlas, maps.Count);
                maps.Add(new LightmapData { lightmapColor = binding.atlas });
            }
            if (maps.Count != originalCount) LightmapSettings.lightmaps = maps.ToArray();
            foreach (var binding in surfaces)
            {
                if (!binding.target || !binding.atlas) continue;
                binding.target.lightmapIndex = byTexture[binding.atlas];
                binding.target.lightmapScaleOffset = new Vector4(1, 1, 0, 0);
            }
        }
    }
}
