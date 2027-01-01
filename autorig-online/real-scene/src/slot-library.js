// glTF leaves application-specific attributes in extras. Keep alternates out of
// the default hierarchy for viewers which do not know how to switch variants.
export function withSlotLibrary(loader) {
  loader.register(parser => ({
    name: 'REAL_SCENE_slots',
    beforeRoot() {
      const nodes=parser.json.nodes||[]
      const used=new Set(nodes.flatMap(n=>n.children||[]))
      for (const scene of parser.json.scenes||[]) for(const root of scene.nodes||[]) used.add(root)
      for (const node of nodes) {
        const pool=node.extras?.realScene?.optionalChildren
        if(!Array.isArray(pool))continue
        for(const id of pool){
          // The format only accepts unparented leaf meshes. Never splice an
          // already attached node or a graph containing a possible cycle.
          if(!Number.isSafeInteger(id)||id<0||used.has(id)||!nodes[id]||nodes[id]===node||
             nodes[id].mesh==null||nodes[id].children?.length)continue
          const tags=nodes[id].extras
          if(!tags?.suraInset&&!tags?.realScene?.slot)continue
          ;(node.children??=[]).push(id)
          used.add(id)
        }
      }
    }
  }))
  return loader
}

export async function hasSkin(file) {
  if(!file||!/[.](glb|gltf|vrm)$/i.test(file.name))return false
  try{
    const header=new DataView(await file.slice(0,20).arrayBuffer())
    const binary=header.getUint32(0,true)===0x46546c67
    const length=binary?header.getUint32(12,true):file.size
    if(length>16*1024*1024)return false
    const start=binary?20:0
    const doc=JSON.parse(await file.slice(start,start+length).text())
    return !!doc.skins?.length || !!doc.nodes?.some(n=>n.extras?.realScene?.slot)
  }catch{return false}
}

