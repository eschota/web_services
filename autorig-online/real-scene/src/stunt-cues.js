export const stuntCues={
  1:'Running forward down the aisle, hands up in guard, first long stride. Keep her whole figure in frame.',
  150:'The performer takes off. The front knee rises and the rear leg begins to fold. Match the low three-quarter view.',
  186:'First side view of the airborne kick. Hold the straight striking leg at chest height, rear knee bent under the performer. Both boots clear the floor.',
  222:'Direct rear view, back and black hair toward the camera. The striking leg is foreshortened, pointing away down the nave. Keep her face turned away.',
  246:'Orbit has passed behind the performer to the opposite side. She is still suspended in the exact same extended kick.',
  278:'Frontal three-quarter view of the suspended kick. Her straight left leg is horizontal at chest height. The right knee bends backwards, both hands are visible, one in guard. Two completely separate black-clad legs, no skirt or apron around the hips. The entire foot is enclosed in a smooth closed-toe black stunt boot. Keep the sharp eyes, mouth closed and the exact perspective of the camera.',
  330:'The camera finishes its orbit. The extended kick starts to retract, both feet still off the floor.',
  450:'After landing, grounded in a guarded fighting stance. Same location, same performer and clothes.'
}
const moves={
  1:'Track backwards with the running performer as she accelerates down the nave, then takes off. No cut.',
  150:'She pushes off the stone floor, springs forward and extends a high kick, folding the trailing knee. Time slows to a near freeze.',
  186:'The performer remains frozen in midair at full extension. Orbit from side view to behind her. Reveal her back and the nave receding away. She does not rotate.',
  222:'Continue the same arc from behind her back toward her other side. Her kicking pose stays frozen as the cathedral moves in parallax.',
  246:'The camera passes from the opposite side to the front of the suspended performer. Hold the kick motionless and maintain anatomy and silhouette.',
  278:'Keep orbiting through the front toward the starting side, the striking boot gradually retracts. No cut or dissolve.',
  330:'Normal speed resumes. She lowers the kicking leg, lands, then settles into a solid fighting stance. The camera eases to a halt.'
}

export function setStuntDirections(doc) {
  for(const k of doc.aiKeys||[]){
    if(!stuntCues[k.frame])continue
    k.prompt=stuntCues[k.frame]
    k.videoPrompt=moves[k.frame]
    k.videoMode='minimax'
    delete k.explicitVideoMode
  }
}
