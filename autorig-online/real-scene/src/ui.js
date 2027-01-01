import {
  Aperture, ArrowUpRight, ArrowUpFromLine, Axis3d, Blend, Box, Boxes, Camera, Check, ChevronDown, ChevronRight,
  Church, Circle, CirclePlus, ClipboardCopy, Clapperboard,  Copy, Crosshair, Diamond, Download, Ellipsis,
  Eye, EyeOff, FilePlus2, Film, FolderOpen, Focus, Frame, Fullscreen, Grid2x2, Grid3x3, GripVertical, Hand, KeyRound,
  Layers, Lightbulb, Link, LoaderCircle, Maximize2, Minus, MousePointer2, Move3d, Orbit, Pencil, Plus, Redo2,
  Rotate3d, RotateCcw, Save, Scale3d, Scissors, Search, Settings2, Shirt, SlidersHorizontal, Sparkles, Sun, Trash2,
  Undo2, Upload, UserRound, UsersRound, Video, X, Zap, SquareDashed, LockKeyhole, LockKeyholeOpen,
  CircleHelp, Expand, ImageDown, Scan, BoxSelect, PanelLeft, PanelRight, Component, SquareStack, BookOpen, createIcons
} from 'lucide'

const icons={Aperture,ArrowUpRight,ArrowUpFromLine,Axis3d,Blend,Box,Boxes,Camera,Check,ChevronDown,ChevronRight,
  Church,Circle,CirclePlus,ClipboardCopy,Clapperboard,Copy,Crosshair,Diamond,Download,Ellipsis,Eye,EyeOff,
  FilePlus2,Film,FolderOpen,Focus,Frame,Fullscreen,Grid2x2,Grid3x3,GripVertical,Hand,KeyRound,Layers,Lightbulb,
  Link,LoaderCircle,Maximize2,Minus,MousePointer2,Move3d,Orbit,Pencil,Plus,Redo2,Rotate3d,RotateCcw,Save,Scale3d,
  Scissors,Search,Settings2,Shirt,SlidersHorizontal,Sparkles,Sun,Trash2,Undo2,Upload,UserRound,UsersRound,Video,
  X,Zap,SquareDashed,LockKeyhole,LockKeyholeOpen,CircleHelp,Expand,ImageDown,Scan,BoxSelect,PanelLeft,PanelRight,Component,SquareStack,BookOpen}
export const $=selector=>document.querySelector(selector)
export const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))
export const icon=name=>'<i class="icon" data-lucide="'+name+'"></i>'
export const renderIcons=()=>createIcons({icons,attrs:{'stroke-width':1.75}})
export const bt=(action,glyph,title,text='',classes='')=>'<button type="button" data-do="'+esc(action)+'" title="'+esc(title)+'" aria-label="'+esc(title)+'" class="'+(text?'':'square ')+classes+'">'+(glyph?icon(glyph):'')+(text?'<span>'+esc(text)+'</span>':'')+'</button>'
export const opt=(value,text,current)=>'<option value="'+esc(value)+'" '+(value===current?'selected':'')+'>'+esc(text)+'</option>'
export const field=(title,content)=>'<div class="field"><span>'+esc(title)+'</span>'+content+'</div>'
export const group=(title,content,right='')=>'<section class="section"><div class="section-head">'+esc(title)+'<span class="spacer"></span>'+right+'</div>'+content+'</section>'
export const select=(prop,values,current)=>'<select aria-label="'+esc(prop)+'" data-set="'+esc(prop)+'">'+values.map(([v,l])=>opt(v,l,current)).join('')+'</select>'
export const number=(prop,value,step=.01,min=-10000,max=10000,suffix='')=>'<label class="number"><input aria-label="'+esc(prop)+'" type="number" min="'+min+'" max="'+max+'" step="'+step+'" data-set="'+esc(prop)+'" value="'+(+value.toFixed(4))+'">'+(suffix?'<span>'+suffix+'</span>':'')+'</label>'
export const toggle=(prop,on,label)=>field(label,'<label class="switch"><input type="checkbox" aria-label="'+esc(label)+'" data-set="'+prop+'" '+(on?'checked':'')+'><i></i></label>')
export const range=(key,label,value,min,max,step=.01)=>field(label,'<div class="range"><input aria-label="'+esc(label)+'" type="range" data-set="'+key+'" min="'+min+'" max="'+max+'" step="'+step+'" value="'+value+'">'+number(key,value,step,min,max)+'</div>')
export const row=(title,inputs)=>'<div class="vlabel">'+esc(title)+'</div><div class="vec">'+inputs+'</div>'
export const vec=(prop,value,title,step=.01)=>row(title,value.map((v,i)=>'<label class="axis axis-'+i+'"><span>'+'XYZ'[i]+'</span><input type="number" aria-label="'+esc(title)+' '+'XYZ'[i]+'" data-set="'+esc(prop)+'.'+i+'" step="'+step+'" value="'+(+v.toFixed(3))+'"></label>').join(''))
export const itemIcon=obj=>({character:'user-round',camera:'video',cathedral:'church',model:'box',light:'lightbulb'})[obj.kind]
let timer
export function notify(message,delay=3600){
  clearTimeout(timer)
  $('#toast').textContent=message
  timer=setTimeout(()=>$('#toast').textContent='',delay)
}
export async function api(endpoint,opts={}){
  const response=await fetch('/scene/api/'+endpoint,{cache:'no-store',...opts})
  if(!response.ok)throw Error((await response.json().catch(()=>null))?.error||'Request failed ('+response.status+')')
  return response.status===204?null:response.json()
}
export function modal(title,content){
  const el=$('#modal')
  el.innerHTML='<div class="titlebar">'+esc(title)+bt('close','x','Close')+'</div><div class="modal-inner">'+content+'</div>'
  renderIcons()
  if(!el.open)el.showModal()
  return el
}
export function askName(title,current,done){
  const el=modal(title,'<form><input maxlength="96" required id="name" aria-label="Name"><div class="dialog-actions">'+bt('close',null,'Cancel','Cancel')+'<button type="submit" class="primary">Confirm</button></div></form>')
  const input=el.querySelector('input')
  input.value=current
  input.focus()
  input.select()
  el.querySelector('form').onsubmit=async e=>{
    e.preventDefault()
    if(!input.value.trim())return
    el.close()
    try{await done(input.value.trim())}catch(error){notify(error.message)}
  }
}
export function popup(anchor,actions){
  const el=$('#pop')
  const box=anchor.getBoundingClientRect()
  el.innerHTML=actions.map(a=>a?bt(a[0],a[1],a[2],a[2]):'<hr>').join('')
  el.hidden=false
  el.style.left=Math.max(6,Math.min(innerWidth-el.offsetWidth-8,box.left))+'px'
  el.style.top=Math.max(6,Math.min(innerHeight-el.offsetHeight-8,box.bottom+5))+'px'
  renderIcons()
}
export function download(blob,name){
  const a=document.createElement('a')
  const url=URL.createObjectURL(blob)
  a.href=url
  a.download=name
  a.click()
  setTimeout(()=>URL.revokeObjectURL(url),5000)
}

