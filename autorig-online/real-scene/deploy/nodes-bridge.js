import {stillDirection,cinemaSystem} from '../src/identity.js'
export function checkedReference(source) {
  const url = new URL(source);
  if (url.origin !== location.origin || !/^\/renderfin\/render\/real-scene\/[a-f0-9]{48}\.(png|mp4)$/.test(url.pathname) ||
      url.username || url.password || url.search || url.hash) {
    throw new Error('Invalid Real Scene reference.');
  }
  return url.href;
}

function mediaNode(id, y, source) {
  return { id, kind: 'input', entity_type: 'media', value: checkedReference(source),
    x: 60, y, params: { _display_mode: 'medium' } };
}

function shots(graph,data){
  const points=data.frames
  if(points.length<1 || points.length>12 || points.length!==data.times?.length)throw Error('Choose 1 to 12 keyframes.')
  const connect=(from,output,to,input)=>graph.links.push({from,output,to,input})
  const source=i=>data.photo?'photo_'+i:'guide_'+i
  const socket=data.photo?'image_url_string':'value'
  const directions=data.prompt.split('\n').filter(Boolean)
  const addText=(id,x,y,value)=>graph.nodes.push({id,kind:'input',entity_type:'text',x,y,value,params:{}})
  const combine=(id,x,y,inputs)=>{
    graph.nodes.push({id,kind:'service',service:'text_join',x,y,params:{_display_mode:'medium'}})
    inputs.filter(Boolean).forEach((from,i)=>connect(from,'value',id,'text_'+(i+1)))
  }
  const sceneNode=data.scenePrompt?'scene_direction':null
  if(sceneNode)addText(sceneNode,30,24,data.scenePrompt)
  const photos=new Map()
  for(let i=0;i<points.length;i++){
    const y=440+i*1040
    const id='guide_'+i
    const ctx=data.contexts?.[i]||{}
    const camera=ctx.view?.camera
    const portrait=data.portraits?.[i]||data.portrait
    const profile=ctx.view?.objectPrompt
    const prompt=data.stillPrompts?.[i]||ctx.view?.framePrompt||'Keep the specified pose and framing.'
    addText('cue_'+i,30,y,prompt)
    if(profile)addText('objects_'+i,30,y+342,profile)
    graph.nodes.push({...mediaNode(id,y,points[i]),x:910})
    if(data.photo){
      const direction=stillDirection({prompt:'Match the following frame cue.',hasPortrait:!!portrait,referenceGuide:ctx.guide||'',lockFraming:ctx.view?.lockFraming})
      const weights=ctx.view?.guideStrengths||[1,1,1]
      const lens=camera?' Match the '+Number(camera.lens).toFixed(1)+' mm lens of the guide.':''
      addText('layout_'+i,30,y+649,direction+ lens)
      combine('frame_text_'+i,468,y,['layout_'+i,sceneNode,profile?'objects_'+i:null,'cue_'+i])
      graph.nodes.push({id:source(i),kind:'service',service:'qwen_image',x:1390,y,
        params:{mode:'edit',width:1792,height:1008,rs_1:weights[0],rs_2:portrait?weights[1]:weights[2],rs_3:weights[2],system_prompt:cinemaSystem,prompt_translate:false,_display_mode:'medium'}})
      connect('frame_text_'+i,'answer_string',source(i),'prompt')
      connect(id,'value',source(i),'image')
      if(portrait){
        if(!photos.has(portrait)){
          const key='views_'+i
          graph.nodes.push({...mediaNode(key,y+534,portrait),x:468})
          photos.set(portrait,key)
        }
        connect(photos.get(portrait),'value',source(i),'reference_2')
      }
      if(data.depths?.[i]){
        graph.nodes.push({...mediaNode('depth_'+i,y+478,data.depths[i]),x:910})
        connect('depth_'+i,'value',source(i),portrait?'reference_3':'reference_2')
      }
    }
    if(i===0||data.approvedForVideo!==true)continue
    const count=Math.max(124,Math.min(362,Math.round((data.times[i]-data.times[i-1])*24)))
    const clip='take_'+i
    const name='action_'+i
    addText(name,1390,y-430,directions[i-1]||directions[0]||'Continuous camera movement.')
    const movingText='motion_text_'+i
    combine(movingText,1870,y-875,[name,sceneNode,data.contexts?.[i-1]?.view?.objectPrompt?'objects_'+(i-1):null,
      profile?'objects_'+i:null,'cue_'+(i-1),'cue_'+i])
    graph.nodes.push({id:clip,kind:'service',service:'video',x:2310,y:y-795,params:{
      frame_count:count,_frames_auto:false,width:832,height:468,prompt_translate:false,
      checkpoint:'h3ErosMax_beta5_3185144.safetensors',_display_mode:'medium'}})
    connect(movingText,'answer_string',clip,'prompt')
    connect(source(i-1),socket,clip,'image')
    connect(source(i),socket,clip,'image_url_end')
  }
  if(points.length>2&&data.approvedForVideo===true){
    graph.nodes.push({id:'assembly',kind:'service',service:'video_merge',x:2770,y:460,params:{}})
    for(let i=1;i<points.length;i++)connect('take_'+i,'video_url_string','assembly','video_'+i)
  }
  return graph
}

function importPlan(data, instanceId) {
  const name = String(data.filename).replace(/\.[^.]+$/, '').slice(0, 80) || 'Real Scene';
  const graph = { name, instance_id: instanceId, nodes: [], links: [] };
  if (data.frames) return shots(graph,data)
  if (data.blob) {
    graph.nodes.push(mediaNode('source', 90, data.blob));
    return graph;
  }
  const size=data.frameCount<=97?[960,540]:data.frameCount<=121?[832,468]:data.frameCount<=233?[640,352]:[512,288];
  graph.nodes.push(
    mediaNode('keyframe', 30, data.image),
    mediaNode('motion', 500, data.video),
    { id: 'action', kind: 'input', entity_type: 'text', value: data.prompt, x: 495, y: 545, params: {} },
    {
      id: 'transfer', kind: 'service', service: 'video_control', x: 980, y: 130,
      params: { frame_count: data.frameCount, width:size[0],height:size[1], _frames_auto: false, control_channel: data.channel,
        control_strength:.89,
        _display_mode: 'all' },
    },
  );
  graph.links = [['keyframe', 'image'], ['motion', 'control_video_url'], ['action', 'prompt']]
    .map(([from, input]) => ({ from, output: 'value', to: 'transfer', input }));
  if(data.photo){
    graph.nodes.push({id:'photograph',kind:'service',service:'qwen_image',x:485,y:30,params:{
      mode:'edit',width:1280,height:720,prompt_translate:false,
      prompt:'Rephotograph this 3D blocking as a realistic live-action film still. Keep the same characters, ages, facial identity, wardrobe, pose, background geometry, props, lighting, and exact camera framing. Preserve the very first pose and crop. Natural skin and materials, soft filmic contrast, no text.'
    }});
    graph.links[0]={from:'photograph',output:'image_url_string',to:'transfer',input:'image'};
    graph.links.push({from:'keyframe',output:'value',to:'photograph',input:'image'});
  }
  return graph;
}

// Bundled into Real Scene. Register a one-use listener in a new, same-origin
// Nodes tab without modifying Nodes' own scripts or any existing graph.
export function attachNodesBridge(target, nonce) {
  const origin = location.origin;
  const opener = window;
  const isFresh = () => {
    const url = new URL(target.location.href);
    return url.origin === origin && url.pathname === '/nodes' &&
      url.searchParams.get('fromScene') === nonce && !url.searchParams.has('g') &&
      !url.searchParams.has('avatar') && !target.AINodesHost.graphId();
  };
  if (!isFresh()) throw new Error('Nodes has already switched to a different graph.');
  const host = target.AINodesHost;
  const initial = host.signature();
  function receive(event) {
    if (event.origin !== origin || event.source !== opener || event.data?.nonce !== nonce ||
        event.data.type !== 'real-scene:media' || event.ports.length !== 1) return;
    target.removeEventListener('message', receive);
    const reply = event.ports[0];
    try {
      if (target.AINodesHost !== host || !isFresh() || host.signature() !== initial) {
        throw new Error('The new Nodes tab changed before import. Open a fresh tab to retry.');
      }
      const graph = importPlan(event.data, target.crypto.randomUUID());
      host.load(graph);
      const current = host.full();
      if (current.nodes.length !== graph.nodes.length || current.links.length !== graph.links.length ||
          (event.data.video && !host.elementFor('transfer')?.querySelector('[data-param="control_channel"]'))) {
        throw new Error('This version of Nodes does not support the requested graph.');
      }
      for (const node of graph.nodes.filter(item => item.entity_type === 'media')) {
        const element = host.elementFor(node.id);
        if (element?.querySelector('[data-value]')?.value !== node.value) {
          throw new Error('Nodes could not populate a Media input.');
        }
      }
      if (graph.links.length) {
        const transfer = current.nodes.find(node => node.service === 'video_control');
        const configured = event.data.frames || (transfer?.params?.control_channel === event.data.channel &&
          Number(transfer.params.frame_count) === event.data.frameCount);
        if (!configured || !graph.links.every(link => current.links.some(item =>
          item.to === link.to && item.from === link.from && item.input === link.input))) {
          throw new Error('Nodes did not keep the selected motion settings or connections.');
        }
      }
      if (isFresh()) {
        const clean = new URL(target.location.href);
        clean.searchParams.delete('fromScene');
        target.history.replaceState(null, '', clean.pathname + clean.search);
      }
      host.toast?.('Media imported from Real Scene.');
      reply.postMessage({ ok: true });
    } catch (error) {
      reply.postMessage({ ok: false, message: error.message });
    } finally {
      reply.close();
    }
  }
  target.addEventListener('message', receive);
  return () => target.removeEventListener('message', receive);
}
