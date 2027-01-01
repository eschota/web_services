// Parametric orbit with linear angular velocity and continuous ramps at either end.
// Editable keys retain their normal behavior when moved or retimed.
export function orbitPoint(arc,frame){
  const t=Math.min(1,Math.max(0,(frame-arc.start)/(arc.end-arc.start)))
  const r=arc.ramp
  const u=(t<r?t*t/(2*r):t>1-r?1-r-(1-t)**2/(2*r):t-r*.5)/(1-r)
  const a=(arc.angle+360*u)*Math.PI/180
  const [x,y,z]=arc.center
  return [x+arc.radius*Math.sin(a),y+arc.lift*Math.sin(2*Math.PI*u),z+arc.radius*Math.cos(a)]
}
export function sampleArc(a,b,frame){
  const arc=a.orbitArc
  if(!arc||!b||a.frame<arc.start||b.frame>arc.end||a.interpolation!=='linear')return null
  const intact=k=>orbitPoint(arc,k.frame).every((v,i)=>Math.abs(v-k.value[i])<1e-7)
  return intact(a)&&intact(b)?orbitPoint(arc,frame):null
}
