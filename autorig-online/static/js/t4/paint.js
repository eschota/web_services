// AutoRig task viewer: the Texture Painter (2026-11-30).
// Owner: «новая панель Texture Painter. она должна иметь все каналы как в текстурной панели, по умолчанию они все
// включены. работать должна как кисть, как карандаш и как заплатка паттерна … рисовать на всех каналах текстурных выбранным
// инструментом, так же предусмотри ctrl+z, и пипетку цветовую … кнопка отображения для непосредственно текстуры, и
// возможность рисовать на УВ так же как на вьюпорте».
//
// How it works. Every texture of the model gets a 2D canvas of its own size (the truth of the edit); the GPU texture is
// patched rectangle by rectangle (copyTextureToTexture), so a 4K map stays live under the brush. A dab is computed on
// the CPU for the texels it covers, one channel at a time, which is what lets one stroke write the base colour, the
// roughness (G) and the metal (B) of a packed map together. The texel under the cursor comes from the viewer's picking
// pass (viewer.internals.pickAt). The stamp copies texels from a source point (Alt+click) with the stroke's offset, in
// every enabled channel. Undo keeps the tiles a stroke touched.
import * as THREE from 'three';

const KEYS = { alb: 'map', met: 'metalnessMap', rgh: 'roughnessMap', nrm: 'normalMap', emi: 'emissiveMap', ao: 'aoMap' };
const COMP = { alb: [0, 1, 2], met: [2], rgh: [1], nrm: [0, 1, 2], emi: [0, 1, 2], ao: [0] };
const ORDER = ['alb', 'met', 'rgh', 'nrm', 'emi', 'ao'];
const TILE = 128, UNDO_MAX = 40;

const P = {   // en, ru, zh, hi, fa
  title: ['Texture Painter', 'Texture Painter', 'Texture Painter', 'Texture Painter', 'Texture Painter'],
  btn_tip: ['Texture Painter\nPaint on the model or on its UV: brush, pencil, stamp, eyedropper, in every texture channel at once.',
    'Texture Painter\nРисование по модели и по развёртке: кисть, карандаш, штамп, пипетка — сразу во всех каналах текстуры.',
    'Texture Painter\n在模型或 UV 上绘制：画笔、铅笔、图章、吸管，可同时作用于所有贴图通道。',
    'Texture Painter\nमॉडल या UV पर पेंट करें: ब्रश, पेंसिल, स्टैम्प, आईड्रॉपर — सभी टेक्सचर चैनलों में एक साथ।',
    'Texture Painter\nنقاشی روی مدل یا UV: قلم‌مو، مداد، مُهر و قطره‌چکان، هم‌زمان در همهٔ کانال‌های بافت.'],
  brush: ['Brush\nSoft edge.\n⌨ B', 'Кисть\nМягкий край.\n⌨ B', '画笔\n柔边。\n⌨ B', 'ब्रश\nनरम किनारा।\n⌨ B', 'قلم‌مو\nلبهٔ نرم.\n⌨ B'],
  pencil: ['Pencil\nHard edge, exact texels.\n⌨ P', 'Карандаш\nЖёсткий край, точные тексели.\n⌨ P', '铅笔\n硬边，精确到像素。\n⌨ P', 'पेंसिल\nसख्त किनारा, सटीक टेक्सल।\n⌨ P', 'مداد\nلبهٔ سخت، تکسل دقیق.\n⌨ P'],
  stamp: ['Stamp (patch)\nAlt+click picks the source; then paint: the source is copied here in every enabled channel.\n⌨ S',
    'Штамп (заплатка)\nAlt+клик выбирает источник; затем рисуйте: источник переносится сюда во всех включённых каналах.\n⌨ S',
    '图章（修补）\nAlt+点击选取源点；然后绘制：源区域会复制到此处的所有已启用通道。\n⌨ S',
    'स्टैम्प (पैच)\nAlt+क्लिक से सोर्स चुनें; फिर पेंट करें: सोर्स यहाँ हर चालू चैनल में कॉपी होता है।\n⌨ S',
    'مُهر (وصله)\nAlt+کلیک منبع را برمی‌دارد؛ سپس نقاشی کنید: منبع در همهٔ کانال‌های فعال اینجا کپی می‌شود.\n⌨ S'],
  pick: ['Eyedropper\nTakes the colour, roughness and metal under the cursor.\n⌨ I', 'Пипетка\nБерёт цвет, шероховатость и металл под курсором.\n⌨ I',
    '吸管\n吸取光标下的颜色、粗糙度和金属度。\n⌨ I', 'आईड्रॉपर\nकर्सर के नीचे का रंग, Roughness और Metallic लेता है।\n⌨ I', 'قطره‌چکان\nرنگ، زبری و فلز زیر نشانگر را برمی‌دارد.\n⌨ I'],
  size: ['Size', 'Размер', '大小', 'साइज़', 'اندازه'], hard: ['Hardness', 'Жёсткость', '硬度', 'कठोरता', 'سختی'], opac: ['Opacity', 'Непрозрачность', '不透明度', 'ओपेसिटी', 'شفافیت'],
  size_tip: ['Brush size\n⌨ [ ]', 'Размер кисти\n⌨ [ ]', '画笔大小\n⌨ [ ]', 'ब्रश का साइज़\n⌨ [ ]', 'اندازهٔ قلم‌مو\n⌨ [ ]'],
  channels: ['Channels', 'Каналы', '通道', 'चैनल', 'کانال‌ها'],
  ch_alb: ['Albedo\nThe brush colour.', 'Albedo\nЦвет кисти.', 'Albedo\n画笔颜色。', 'Albedo\nब्रश का रंग।', 'Albedo\nرنگ قلم‌مو.'],
  ch_met: ['Metallic\nThe value the brush writes.', 'Metallic\nЗначение, которое пишет кисть.', 'Metallic\n画笔写入的数值。', 'Metallic\nब्रश जो मान लिखता है।', 'Metallic\nمقداری که قلم‌مو می‌نویسد.'],
  ch_rgh: ['Roughness\nThe value the brush writes.', 'Roughness\nЗначение, которое пишет кисть.', 'Roughness\n画笔写入的数值。', 'Roughness\nब्रश जो मान लिखता है।', 'Roughness\nمقداری که قلم‌مو می‌نویسد.'],
  ch_nrm: ['Normal\nThe brush flattens the normal map.', 'Normal\nКисть выравнивает карту нормалей.', 'Normal\n画笔会抹平法线贴图。', 'Normal\nब्रश Normal मैप को समतल करता है।', 'Normal\nقلم‌مو نقشهٔ Normal را صاف می‌کند.'],
  ch_emi: ['Emissive\nThe glow colour.', 'Emissive\nЦвет свечения.', 'Emissive\n发光颜色。', 'Emissive\nचमक का रंग।', 'Emissive\nرنگ درخشش.'],
  ch_ao: ['AO\nThe value the brush writes.', 'AO\nЗначение, которое пишет кисть.', 'AO\n画笔写入的数值。', 'AO\nब्रश जो मान लिखता है।', 'AO\nمقداری که قلم‌مو می‌نویسد.'],
  ch_none: ['{c}\nThis model has no such texture.', '{c}\nУ модели нет такой текстуры.', '{c}\n此模型没有该贴图。', '{c}\nइस मॉडल में यह टेक्सचर नहीं है।', '{c}\nاین مدل چنین بافتی ندارد.'],
  undo: ['Undo\n⌨ Ctrl+Z', 'Отменить\n⌨ Ctrl+Z', '撤销\n⌨ Ctrl+Z', 'पूर्ववत\n⌨ Ctrl+Z', 'واگرد\n⌨ Ctrl+Z'],
  redo: ['Redo\n⌨ Ctrl+Shift+Z', 'Вернуть\n⌨ Ctrl+Shift+Z', '重做\n⌨ Ctrl+Shift+Z', 'फिर से करें\n⌨ Ctrl+Shift+Z', 'ازنو\n⌨ Ctrl+Shift+Z'],
  uv: ['Texture', 'Текстура', '贴图', 'टेक्सचर', 'بافت'],
  uv_tip: ['Texture view\nShows the texture itself; you can paint on the UV as on the model.\n⌨ U', 'Вид текстуры\nПоказывает саму текстуру; по развёртке можно рисовать так же, как по модели.\n⌨ U',
    '贴图视图\n显示贴图本身；可以像在模型上一样在 UV 上绘制。\n⌨ U', 'टेक्सचर व्यू\nटेक्सचर खुद दिखाता है; UV पर मॉडल की तरह पेंट किया जा सकता है।\n⌨ U', 'نمای بافت\nخودِ بافت را نشان می‌دهد؛ می‌توان روی UV مثل مدل نقاشی کرد.\n⌨ U'],
  uv_wire: ['UV edges', 'Сетка UV', 'UV 网格', 'UV किनारे', 'لبه‌های UV'],
  save: ['Download textures', 'Скачать текстуры', '下载贴图', 'टेक्सचर डाउनलोड करें', 'دانلود بافت‌ها'],
  save_tip: ['Download the edited textures as PNG files.', 'Скачать отредактированные текстуры файлами PNG.', '将编辑后的贴图下载为 PNG 文件。', 'एडिट किए हुए टेक्सचर PNG फ़ाइलों में डाउनलोड करें।', 'بافت‌های ویرایش‌شده را به‌صورت PNG دانلود کنید.'],
  close: ['Close the painter\n⌨ Esc', 'Закрыть рисование\n⌨ Esc', '关闭绘制\n⌨ Esc', 'पेंटर बंद करें\n⌨ Esc', 'بستن نقاشی\n⌨ Esc'],
  hint: ['Alt: eyedropper (stamp: source) · Shift+drag: straight line · click, then Shift+click: line between · Ctrl+drag: turn the camera · Alt+wheel or [ ]: size · Shift+wheel: hardness · Alt+right drag: size and hardness · 1–0: opacity · Ctrl+Z: undo · Ctrl+S: save',
    'Alt — пипетка (у штампа — источник) · Shift+тянуть — ровная линия · клик, затем Shift+клик — линия между точками · Ctrl+тянуть — вращать камеру · Alt+колесо или [ ] — размер · Shift+колесо — жёсткость · Alt+правая кнопка, тянуть — размер и жёсткость · 1–0 — непрозрачность · Ctrl+Z — отмена · Ctrl+S — сохранить',
    'Alt：吸管（图章：源点）· Shift+拖动：直线 · 点击后 Shift+点击：两点连线 · Ctrl+拖动：旋转相机 · Alt+滚轮或 [ ]：大小 · Shift+滚轮：硬度 · Alt+右键拖动：大小和硬度 · 1–0：不透明度 · Ctrl+Z：撤销 · Ctrl+S：保存',
    'Alt: आईड्रॉपर (स्टैम्प: सोर्स) · Shift+ड्रैग: सीधी रेखा · क्लिक, फिर Shift+क्लिक: दो बिंदुओं के बीच रेखा · Ctrl+ड्रैग: कैमरा घुमाएँ · Alt+व्हील या [ ]: साइज़ · Shift+व्हील: कठोरता · Alt+दायाँ ड्रैग: साइज़ और कठोरता · 1–0: ओपेसिटी · Ctrl+Z: पूर्ववत · Ctrl+S: सेव',
    'Alt: قطره‌چکان (مُهر: منبع) · Shift+کشیدن: خط راست · کلیک، سپس Shift+کلیک: خط بین دو نقطه · Ctrl+کشیدن: چرخاندن دوربین · Alt+چرخ یا [ ]: اندازه · Shift+چرخ: سختی · Alt+کشیدن با دکمهٔ راست: اندازه و سختی · 1–0: شفافیت · Ctrl+Z: واگرد · Ctrl+S: ذخیره'],
  src_set: ['Stamp source set', 'Источник штампа выбран', '已设置图章源点', 'स्टैम्प सोर्स सेट हुआ', 'منبع مُهر تعیین شد'],
  src_need: ['Alt+click first: pick the stamp source', 'Сначала Alt+клик: выберите источник штампа', '请先 Alt+点击选取图章源点', 'पहले Alt+क्लिक करें: स्टैम्प सोर्स चुनें', 'ابتدا Alt+کلیک: منبع مُهر را انتخاب کنید'],
  no_tex: ['This model has no textures to paint on', 'У модели нет текстур для рисования', '此模型没有可绘制的贴图', 'इस मॉडल में पेंट करने के लिए टेक्सचर नहीं हैं', 'این مدل بافتی برای نقاشی ندارد'],
  st_auto: ['Your edits are saved in the task automatically.', 'Правки сохраняются в задаче автоматически.', '您的修改会自动保存到任务中。', 'आपके बदलाव टास्क में अपने-आप सेव होते हैं।', 'ویرایش‌های شما خودکار در تسک ذخیره می‌شود.'],
  st_wait: ['Saving…', 'Сохранение…', '正在保存…', 'सेव हो रहा है…', 'در حال ذخیره…'],
  st_saving: ['Saving…', 'Сохранение…', '正在保存…', 'सेव हो रहा है…', 'در حال ذخیره…'],
  st_saved: ['Saved in the task. Everyone with the link sees it.', 'Сохранено в задаче. Так модель видят все по ссылке.', '已保存到任务。所有打开链接的人都能看到。', 'टास्क में सेव हुआ। लिंक खोलने वाले सभी को यही दिखेगा।', 'در تسک ذخیره شد. هر کس لینک را باز کند همین را می‌بیند.'],
  st_err: ['Not saved', 'Не сохранено', '未保存', 'सेव नहीं हुआ', 'ذخیره نشد'],
  st_guest: ['Your edits stay in this browser: only the task owner saves them in the task.', 'Правки остаются в этом браузере: в задачу их сохраняет только владелец.', '修改仅保留在此浏览器中：只有任务所有者可以保存到任务。', 'बदलाव इसी ब्राउज़र में रहते हैं: टास्क में सिर्फ़ उसका मालिक सेव करता है।', 'ویرایش‌ها در همین مرورگر می‌مانند: فقط مالک تسک آن‌ها را در تسک ذخیره می‌کند.'],
  st_big: ['the texture is too large', 'текстура слишком большая', '贴图过大', 'टेक्सचर बहुत बड़ा है', 'بافت خیلی بزرگ است'],
  reset: ['Restore original textures', 'Вернуть исходные текстуры', '恢复原始贴图', 'मूल टेक्सचर वापस लाएँ', 'بازگرداندن بافت‌های اصلی'],
  reset_sure: ['Click again: everything painted will be deleted', 'Нажмите ещё раз: всё нарисованное будет удалено', '再次点击：所有绘制内容将被删除', 'फिर क्लिक करें: पेंट किया हुआ सब हट जाएगा', 'دوباره کلیک کنید: همهٔ نقاشی‌ها حذف می‌شود'],
  st_idle: ['Edits go to the task only when you press Save.', 'Правки попадут в задачу только по кнопке «Сохранить в задачу».', '只有点击“保存到任务”后，修改才会进入任务。', 'बदलाव टास्क में तभी जाएँगे जब आप «टास्क में सेव करें» दबाएँगे।', 'ویرایش‌ها فقط با زدن «ذخیره در تسک» وارد تسک می‌شوند.'],
  st_dirty: ['Unsaved changes. Press Save to task.', 'Есть несохранённые правки. Нажмите «Сохранить в задачу».', '有未保存的修改。请点击“保存到任务”。', 'बिना सेव किए बदलाव हैं। «टास्क में सेव करें» दबाएँ।', 'تغییرات ذخیره‌نشده دارید. «ذخیره در تسک» را بزنید.'],
  save_task: ['Save to task', 'Сохранить в задачу', '保存到任务', 'टास्क में सेव करें', 'ذخیره در تسک'],
  save_task_tip: ['Save the painted textures in the task: everyone with the link will see them.\n⌨ Ctrl+S', 'Сохранить нарисованные текстуры в задаче: их увидят все по ссылке.\n⌨ Ctrl+S',
    '将绘制的贴图保存到任务：所有打开链接的人都能看到。\n⌨ Ctrl+S', 'पेंट किए टेक्सचर टास्क में सेव करें: लिंक खोलने वाले सभी देखेंगे।\n⌨ Ctrl+S', 'بافت‌های نقاشی‌شده را در تسک ذخیره کنید: هر کس لینک را باز کند آن‌ها را می‌بیند.\n⌨ Ctrl+S'],
  smooth: ['Smooth seams\nBlends what is under the brush along the surface: evens out seams and patches between UV islands, textures and texel densities. Opacity is the strength; go over a place again for more.\n⌨ R',
    'Сглаживание швов\nСмешивает то, что под кистью, по поверхности: выравнивает швы и заплатки между островами развёртки, текстурами и разной плотностью текселей. Непрозрачность — сила; пройдите ещё раз, чтобы усилить.\n⌨ R',
    '平滑接缝\n沿表面混合画笔下的内容：抹平 UV 岛、贴图和不同纹素密度之间的接缝与补丁。不透明度即强度；再刷一次效果更强。\n⌨ R',
    'सीम स्मूद\nब्रश के नीचे की सतह को मिलाता है: UV आइलैंड, टेक्सचर और अलग टेक्सल घनत्व के बीच की सीम और पैच बराबर करता है। ओपेसिटी = ताकत; ज़्यादा असर के लिए दोबारा फेरें।\n⌨ R',
    'هموارسازی درز\nآنچه زیر قلم‌مو است را روی سطح درهم می‌آمیزد: درزها و وصله‌های بین جزیره‌های UV، بافت‌ها و تراکم‌های مختلف تکسل را یکدست می‌کند. شفافیت یعنی شدت؛ برای اثر بیشتر دوباره بکشید.\n⌨ R'],
  smooth_model: ['The seam tool works on the model, not in the texture view', 'Сглаживание швов работает по модели, а не в виде текстуры', '接缝平滑在模型上使用，不在贴图视图中', 'सीम स्मूद मॉडल पर काम करता है, टेक्सचर व्यू में नहीं', 'هموارسازی درز روی مدل کار می‌کند، نه در نمای بافت'],
  show: ['Show', 'Показывать', '显示', 'दिखाएँ', 'نمایش'],
  show_all: ['The whole material\nThe model with all its channels and the light.', 'Весь материал\nМодель со всеми каналами и светом.', '完整材质\n包含所有通道和光照的模型。', 'पूरा मटीरियल\nसभी चैनलों और रोशनी के साथ मॉडल।', 'کل متریال\nمدل با همهٔ کانال‌ها و نور.'],
  show_ch: ['{c} only\nThe model shows this channel as an image, without light: paint straight on it.', 'Только {c}\nМодель показывает этот канал как картинку, без света: рисуйте прямо по нему.',
    '仅 {c}\n模型以图像方式显示该通道，无光照：可直接在其上绘制。', 'सिर्फ़ {c}\nमॉडल इस चैनल को बिना रोशनी के तस्वीर की तरह दिखाता है: सीधे इसी पर पेंट करें।', 'فقط {c}\nمدل این کانال را مثل تصویر و بدون نور نشان می‌دهد: مستقیم روی آن نقاشی کنید.'],
  st_prep: ['Preparing {i} of {n}…', 'Подготовка {i} из {n}…', '正在准备 {i}/{n}…', 'तैयारी {i}/{n}…', 'آماده‌سازی {i} از {n}…'],
  st_up: ['Saving {p}% · {a} of {b} MB', 'Сохранение {p}% · {a} из {b} МБ', '正在保存 {p}% · {a}/{b} MB', 'सेव हो रहा है {p}% · {b} में से {a} MB', 'در حال ذخیره {p}٪ · {a} از {b} مگابایت'],
  st_cancel: ['Saving cancelled. The changes are still unsaved.', 'Сохранение отменено. Правки остались несохранёнными.', '已取消保存。修改仍未保存。', 'सेव रद्द हुआ। बदलाव अब भी बिना सेव के हैं।', 'ذخیره لغو شد. تغییرات هنوز ذخیره نشده‌اند.'],
  cancel: ['Cancel', 'Отменить', '取消', 'रद्द करें', 'لغو'],
  nothing: ['Nothing to undo', 'Отменять нечего', '没有可撤销的操作', 'पूर्ववत करने को कुछ नहीं', 'چیزی برای واگرد نیست'],
};

export function painterText(lang) {                      // the button's words, before the painter itself is built
  const i = Math.max(0, ['en', 'ru', 'zh', 'hi', 'fa'].indexOf(lang));
  return { title: P.title[i], tip: P.btn_tip[i] };
}

// The textures the owner painted earlier and saved in the task: laid over the model's own maps as soon as the model is
// in. An entry's canvas is the same one the painter then draws on.
export async function loadSavedPaint(viewer, taskId) {
  const out = { canSave: false, applied: 0 };
  let body = null;
  try {
    const r = await fetch(`/api/t4/paint/${encodeURIComponent(taskId)}`, { credentials: 'same-origin', cache: 'no-store', headers: { Accept: 'application/json' } });
    if (!r.ok) return out;
    body = await r.json();
  } catch (e) { return out; }
  if (!body) return out;
  out.canSave = !!body.can_save;
  const doc = body.paint, I = viewer.internals, list = (I.tex && I.tex.list) || [];
  if (!doc || !doc.tex || doc.n !== list.length) return out;
  const size = I.tex.size;
  const load = async (url) => { const img = new Image(); img.src = url; await img.decode(); return img; };
  await Promise.all(Object.entries(doc.tex).map(async ([k, v]) => {
    const e = list[Number(k)];
    if (!e || e.paint || e.w !== v.w || e.h !== v.h) return;
    const patches = v.patches || [];
    let full = null, imgs = [];
    try {
      if (v.full !== false && v.url) full = await load(v.url);
      imgs = await Promise.all(patches.map((q) => load(q.url)));
    } catch (err) { return; }                               // a file is missing: the model keeps its own texture
    if (!full && !imgs.length) return;
    if (viewer.internals.tex.list !== list || e.paint) return;        // another model came in meanwhile
    const cv = document.createElement('canvas');
    cv.width = e.w; cv.height = e.h;
    const ctx = cv.getContext('2d', { willReadFrequently: true });
    ctx.drawImage(full || e.orig.image, 0, 0, e.w, e.h);
    patches.forEach((q, i) => { ctx.clearRect(q.x, q.y, q.w, q.h); ctx.drawImage(imgs[i], q.x, q.y); });
    e.paint = { cv, ctx, dirty: null, mip: e.orig.generateMipmaps, min: e.orig.minFilter, saved: true, patches: patches.length };
    e.orig.source = new THREE.Source(cv);
    e.orig.needsUpdate = true;
    for (const c of Object.keys(e.cache || {})) { e.cache[c].dispose(); delete e.cache[c]; }
    out.applied += 1;
  }));
  if (out.applied && viewer.internals.tex.list === list) { viewer.setTexSize(size); I.redraw(); }
  return out;
}

export function createPainter({ viewer, stage, lang, toast, el, onState, store }) {
  const li = Math.max(0, ['en', 'ru', 'zh', 'hi', 'fa'].indexOf(lang));
  const t = (k, vars) => { let s = (P[k] || [k])[li] || (P[k] || [k])[0]; if (vars) for (const [a, b] of Object.entries(vars)) s = s.replace(`{${a}}`, b); return s; };
  const ICON = {
    brush: '<path d="M14.5 4.5l5 5-8.2 8.2-5-5z"/><path d="M6.3 12.7c-2 .6-2.6 2.2-2.6 4.6 0 1-.5 1.8-1.2 2.3 3 .7 6.6.3 8.8-1.9"/>',
    pencil: '<path d="M4 20l1.2-4.6L16.5 4.1a2 2 0 0 1 2.8 0l.6.6a2 2 0 0 1 0 2.8L8.6 18.8z"/><path d="M14.6 6l3.4 3.4"/>',
    stamp: '<path d="M9.5 3.5h5l-1 6.2 4.6 2.3v3.5H5.9V12l4.6-2.3z"/><path d="M4.5 20.5h15"/>',
    pick: '<path d="M14 6.5l3.5 3.5M12.2 8.3L5 15.5V19h3.5l7.2-7.2"/><path d="M15.2 3.8a2.4 2.4 0 0 1 3.4 0l1.6 1.6a2.4 2.4 0 0 1 0 3.4l-2 2-5-5z"/>',
    undo: '<path d="M8 7L4 11l4 4"/><path d="M4 11h9.5a5.5 5.5 0 0 1 0 11H9"/>', redo: '<path d="M16 7l4 4-4 4"/><path d="M20 11h-9.5a5.5 5.5 0 0 0 0 11H15"/>',
    uv: '<rect x="3.5" y="3.5" width="17" height="17" rx="2"/><path d="M3.5 9.5h17M3.5 15h17M9.5 3.5v17M15 3.5v17"/>',
    save: '<path d="M12 4v11M7.5 10.5L12 15l4.5-4.5M5 20h14"/>',
    smooth: '<path d="M12 3.5c3.3 4.1 5.6 7.1 5.6 10.1a5.6 5.6 0 0 1-11.2 0c0-3 2.3-6 5.6-10.1z"/><path d="M9.2 14.2a2.9 2.9 0 0 0 2.4 2.6"/>',
    all: '<circle cx="12" cy="12" r="8.2"/><path d="M8.2 9.2a5 5 0 0 1 4.6-2.4"/>',
    keep: '<path d="M5 4h11l3 3v13H5z"/><path d="M8.5 4v5h6.5V4M8 20v-6h8v6"/>',
    alb: '<path d="M12 3a9 9 0 1 0 0 18c1 0 1.6-.8 1.6-1.6 0-.5-.2-.8-.4-1.1-.3-.3-.4-.7-.4-1.1 0-.9.7-1.6 1.6-1.6h1.9A4.7 4.7 0 0 0 21 11.9C21 7 17 3 12 3z"/><circle cx="7.5" cy="11" r="1.1"/><circle cx="10.6" cy="7.3" r="1.1"/><circle cx="15.2" cy="7.5" r="1.1"/>',
    met: '<path d="M3 18.5h18l-3.4-7.5H6.4z"/><path d="M6.4 11l2.3-4.5h6.6l2.3 4.5"/><path d="M8.5 16.5l2.6-4"/>',
    rgh: '<path d="M2.5 17l2.4-3.2 2.4 3.2 2.4-3.2 2.4 3.2 2.4-3.2 2.4 3.2 2.4-3.2 2.4 3.2"/><path d="M7.6 10.4L5.8 5M12 9.8V3.6M16.4 10.4L18.2 5"/>',
    nrm: '<path d="M3 19q9-7 18 0"/><path d="M12 15.4V5.5M9 8.5l3-3 3 3"/>',
    emi: '<circle cx="12" cy="12" r="3.6"/><path d="M12 2.8v2.6M12 18.6v2.6M2.8 12h2.6M18.6 12h2.6M5.5 5.5l1.8 1.8M16.7 16.7l1.8 1.8M18.5 5.5l-1.8 1.8M7.3 16.7l-1.8 1.8"/>',
    ao: '<circle cx="12" cy="11" r="7.2"/><path d="M12 3.8a7.2 7.2 0 0 0 0 14.4z" fill="currentColor" stroke="none" opacity=".55"/><path d="M5 21h14"/>',
  };
  const svg = (k) => `<svg viewBox="0 0 24 24" aria-hidden="true">${ICON[k]}</svg>`;
  const S = {
    on: false, tool: 'brush', size: 34, hard: 60, opac: 100, color: '#e23b3b', emi: '#ffd060', met: 0, rgh: 0.5, ao: 1,
    ch: { alb: true, met: true, rgh: true, nrm: true, emi: true, ao: true },
    undo: [], redo: [], stroke: null, source: null, uvOpen: false, uvWire: false, uvChan: 'alb', uvMat: null, uvView: { s: 1, x: 0, y: 0 },
    prev: null, lastR: 0.01, dirtyUv: false,
  };
  let I = null;                                          // viewer.internals while the painter is open
  const sets = new Map();                                // material -> { alb: entry, ... } (the texture entries it uses)
  const paints = new Set();                              // entries with a canvas

  // ---------------------------------------------------------------- the canvases
  function entryOf(mat, ch) { return (I.tex.list || []).find((e) => e.uses.some(([m, k]) => m === mat && k === KEYS[ch])) || null; }
  function prepare() {
    sets.clear();
    for (const mat of I.mats) {
      const set = {};
      for (const ch of ORDER) { const e = entryOf(mat, ch); if (e) set[ch] = e; }
      if (Object.keys(set).length) sets.set(mat, set);
    }
    for (const e of I.tex.list || []) {
      if (!e.paint) {
        const cv = document.createElement('canvas');
        cv.width = e.w; cv.height = e.h;
        const ctx = cv.getContext('2d', { willReadFrequently: true });
        ctx.drawImage(e.orig.image, 0, 0, e.w, e.h);
        e.paint = { cv, ctx, dirty: null, mip: e.orig.generateMipmaps, min: e.orig.minFilter };
        e.orig.source = new THREE.Source(cv);
      }
      // while painting the map has no mip levels: a patched rectangle is visible at once at any distance
      e.orig.generateMipmaps = false; e.orig.minFilter = THREE.LinearFilter; e.orig.needsUpdate = true;
      paints.add(e);
    }
    return sets.size > 0;
  }
  function release() {
    for (const e of paints) {
      e.orig.generateMipmaps = e.paint.mip; e.orig.minFilter = e.paint.min; e.orig.needsUpdate = true;   // the mip levels of the painted map
      for (const k of Object.keys(e.cache || {})) { e.cache[k].dispose(); delete e.cache[k]; }          // smaller sizes are rebuilt from it
    }
    paints.clear();
    I.redraw();
  }
  function addDirty(e, x, y, w, h) {
    const d = e.paint.dirty;
    if (!d) e.paint.dirty = { x0: x, y0: y, x1: x + w, y1: y + h };
    else { d.x0 = Math.min(d.x0, x); d.y0 = Math.min(d.y0, y); d.x1 = Math.max(d.x1, x + w); d.y1 = Math.max(d.y1, y + h); }
    mark(e, x, y, w, h);                                   // goes to the task with the next save
  }
  // The rectangles changed since the last save (the save sends them, not the whole map). A new one merges with those
  // it touches; more than ten become one.
  function mark(e, x, y, w, h) {
    e.paint.changed = true;
    const R = e.paint.rects || (e.paint.rects = []);
    let r = { x0: x, y0: y, x1: x + w, y1: y + h };
    for (let i = R.length - 1; i >= 0; i--) {
      const q = R[i];
      if (q.x0 - 48 <= r.x1 && q.x1 + 48 >= r.x0 && q.y0 - 48 <= r.y1 && q.y1 + 48 >= r.y0) {
        r = { x0: Math.min(q.x0, r.x0), y0: Math.min(q.y0, r.y0), x1: Math.max(q.x1, r.x1), y1: Math.max(q.y1, r.y1) };
        R.splice(i, 1);
        i = R.length;
      }
    }
    R.push(r);
    if (R.length > 10) {
      const u = R.reduce((a, q) => ({ x0: Math.min(a.x0, q.x0), y0: Math.min(a.y0, q.y0), x1: Math.max(a.x1, q.x1), y1: Math.max(a.y1, q.y1) }));
      R.length = 0; R.push(u);
    }
  }
  function flush() {                                      // the touched rectangle of every canvas goes to its GPU texture
    let any = false;
    for (const e of paints) {
      const d = e.paint.dirty;
      if (!d) continue;
      e.paint.dirty = null;
      const w = d.x1 - d.x0, h = d.y1 - d.y0;
      if (w < 1 || h < 1) continue;
      const img = e.paint.ctx.getImageData(d.x0, d.y0, w, h);
      const src = new THREE.DataTexture(new Uint8Array(img.data.buffer), w, h, THREE.RGBAFormat, THREE.UnsignedByteType);
      src.colorSpace = e.orig.colorSpace; src.flipY = false; src.generateMipmaps = false; src.needsUpdate = true;
      try { I.renderer.copyTextureToTexture(src, e.orig, null, new THREE.Vector2(d.x0, d.y0)); } catch (err) { e.orig.needsUpdate = true; }
      src.dispose();
      any = true;
    }
    if (any) { I.redraw(); S.dirtyUv = true; }
  }

  // ---------------------------------------------------------------- a dab
  const hex = (c) => [parseInt(c.slice(1, 3), 16), parseInt(c.slice(3, 5), 16), parseInt(c.slice(5, 7), 16)];
  function opsFor(set) {                                   // entry -> [[component, value 0..255], ...] for the enabled channels
    const by = new Map();
    const add = (e, c, v) => { if (!by.has(e)) by.set(e, []); by.get(e).push([c, v]); };
    for (const ch of ORDER) {
      const e = set[ch];
      if (!e || !S.ch[ch]) continue;
      if (ch === 'alb') hex(S.color).forEach((v, i) => add(e, i, v));
      else if (ch === 'emi') hex(S.emi).forEach((v, i) => add(e, i, v));
      else if (ch === 'nrm') [128, 128, 255].forEach((v, i) => add(e, i, v));
      else add(e, COMP[ch][0], Math.round(255 * S[ch]));
    }
    return by;
  }
  function saveTiles(e, x, y, w, h) {                      // the stroke keeps what was there before it, tile by tile
    const st = S.stroke;
    if (!st) return;
    for (let ty = Math.floor(y / TILE); ty <= Math.floor((y + h - 1) / TILE); ty++) {
      for (let tx = Math.floor(x / TILE); tx <= Math.floor((x + w - 1) / TILE); tx++) {
        const key = `${paintId(e)}:${tx}:${ty}`;
        if (st.seen.has(key)) continue;
        st.seen.add(key);
        const px = tx * TILE, py = ty * TILE, pw = Math.min(TILE, e.w - px), ph = Math.min(TILE, e.h - py);
        if (pw > 0 && ph > 0) st.tiles.push({ e, x: px, y: py, data: e.paint.ctx.getImageData(px, py, pw, ph) });
      }
    }
  }
  let nextId = 1;
  const paintId = (e) => (e.paint.id || (e.paint.id = nextId++));
  // u, v: where; rUV: the radius as a share of the texture; off: the stamp's offset in UV (null = paint the values)
  function dab(mat, u, v, rUV, off) {
    const set = sets.get(mat);
    if (!set) return;
    const by = opsFor(set);
    const hardK = S.tool === 'pencil' ? 1 : S.hard / 100, alpha0 = S.opac / 100;
    for (const [e, ops] of by) {
      const r = Math.max(0.5, rUV * e.w), cx = u * e.w, cy = v * e.h;
      const x0 = Math.max(0, Math.floor(cx - r)), y0 = Math.max(0, Math.floor(cy - r));
      const x1 = Math.min(e.w, Math.ceil(cx + r) + 1), y1 = Math.min(e.h, Math.ceil(cy + r) + 1);
      const w = x1 - x0, h = y1 - y0;
      if (w < 1 || h < 1) continue;
      saveTiles(e, x0, y0, w, h);
      const img = e.paint.ctx.getImageData(x0, y0, w, h), d = img.data;
      let sd = null, ox = 0, oy = 0;
      if (off) {
        ox = Math.round(off.u * e.w); oy = Math.round(off.v * e.h);
        sd = e.paint.ctx.getImageData(x0 + ox, y0 + oy, w, h).data;      // outside the image it is transparent: skipped below
      }
      const comps = off ? [...new Set(ops.map((o) => o[0]))] : null;
      for (let py = 0; py < h; py++) {
        for (let px = 0; px < w; px++) {
          const dx = x0 + px + 0.5 - cx, dy = y0 + py + 0.5 - cy, dist = Math.sqrt(dx * dx + dy * dy) / r;
          if (dist > 1) continue;
          let a = alpha0;
          if (S.tool !== 'pencil' && dist > hardK) { const k = (1 - dist) / Math.max(1e-4, 1 - hardK); a *= k * k * (3 - 2 * k); }
          if (a <= 0.003) continue;
          const i = (py * w + px) * 4;
          if (off) {
            const sx = x0 + px + ox, sy = y0 + py + oy;
            if (sx < 0 || sy < 0 || sx >= e.w || sy >= e.h) continue;
            for (const c of comps) d[i + c] = d[i + c] + (sd[i + c] - d[i + c]) * a;
          } else for (const [c, val] of ops) d[i + c] = d[i + c] + (val - d[i + c]) * a;
          d[i + 3] = 255;
        }
      }
      e.paint.ctx.putImageData(img, x0, y0);
      addDirty(e, x0, y0, w, h);
    }
  }

  // ---------------------------------------------------------------- saving in the task
  const SV = { timer: 0, busy: false, sure: 0 };
  const statusEl = el('p', { class: 't4-pt-status' });
  const resetBtn = el('button', { type: 'button', class: 't4-pt-reset', hidden: true });
  const saveBtn = el('button', { type: 'button', class: 't4-btn t4-pt-save', hidden: true, title: t('save_task_tip') });
  saveBtn.innerHTML = `${svg('keep')}<span>${t('save_task')}</span>`;
  const anyChanged = () => !!I && (I.tex.list || []).some((e) => e.paint && e.paint.changed);
  const canSave = () => !!(store && store.canSave());
  const hasSaved = () => !!I && (I.tex.list || []).some((e) => e.paint && e.paint.saved);
  function setStatus(k, extra) {
    statusEl.className = `t4-pt-status ${k}`;
    statusEl.textContent = t(`st_${k}`) + (extra ? ` (${extra})` : '');
    resetBtn.hidden = !(canSave() && hasSaved());
    resetBtn.textContent = t('reset'); SV.sure = 0;
    saveBtn.hidden = !canSave();
    saveBtn.disabled = SV.busy || !anyChanged();
  }
  // Nothing is sent while the owner paints (owner: «не надо каждый чих сохранять»): a stroke only marks the task as
  // having unsaved changes. The save happens on the button, on Ctrl+S and with the export of the textures.
  function saveSoon() { setStatus(!canSave() ? 'guest' : 'dirty'); }
  addEventListener('beforeunload', (e) => { if (canSave() && anyChanged()) { e.preventDefault(); e.returnValue = ''; } });
  const progEl = el('div', { class: 't4-pt-prog', hidden: true }, el('i', {}));
  const cancelBtn = el('button', { type: 'button', class: 't4-pt-reset t4-pt-cancel', hidden: true }, t('cancel'));
  cancelBtn.onclick = () => { SV.cancel = true; if (SV.xhr) SV.xhr.abort(); };
  const mb = (n) => (n / 1048576).toFixed(n < 10485760 ? 1 : 0);
  function progress(text, share) {
    statusEl.className = 't4-pt-status saving';
    statusEl.textContent = text;
    progEl.hidden = false; cancelBtn.hidden = false;
    progEl.firstChild.style.width = `${Math.round(100 * Math.max(0, Math.min(1, share)))}%`;
  }
  const put = (url, blob, onLoaded) => new Promise((res, rej) => {
    const x = new XMLHttpRequest();
    SV.xhr = x;
    x.open('PUT', url);
    x.withCredentials = true;
    x.setRequestHeader('Content-Type', 'image/png');
    x.upload.onprogress = (e) => onLoaded(e.loaded);
    x.onload = () => res(x.status);
    x.onerror = () => rej(new Error('network'));
    x.onabort = () => rej(new Error('abort'));
    x.send(blob);
  });
  const toPng = (cv) => new Promise((res) => cv.toBlob(res, 'image/png'));
  async function saveNow(passed) {
    clearTimeout(SV.timer);
    if (!canSave() || !I) return;
    if (SV.busy) return;
    const list = I.tex.list || [], todo = list.filter((e) => e.paint && e.paint.changed);
    if (!todo.length) return;
    if (passed !== true && store.gate && !(await store.gate('save'))) return;   // the plan; the page shows the offer
    if (SV.busy) return;
    SV.busy = true; SV.cancel = false;
    saveBtn.disabled = true;
    // what goes up: the changed rectangles, or the whole map when most of it changed (or it has too many patches)
    const jobs = [];
    for (const e of todo) {
      const rects = (e.paint.rects || []).map((r) => ({ x: Math.max(0, r.x0), y: Math.max(0, r.y0), w: Math.min(e.w, r.x1) - Math.max(0, r.x0), h: Math.min(e.h, r.y1) - Math.max(0, r.y0) })).filter((r) => r.w > 0 && r.h > 0);
      const area = rects.reduce((a, r) => a + r.w * r.h, 0);
      const whole = !rects.length || area > 0.6 * e.w * e.h || (e.paint.patches || 0) + rects.length > 200;
      e.paint.sending = { rects: e.paint.rects || [] };
      e.paint.rects = []; e.paint.changed = false;          // strokes made while the save runs are the next save's
      if (whole) jobs.push({ e, whole: true }); else for (const r of rects) jobs.push({ e, r });
    }
    let fail = '';
    try {
      for (let i = 0; i < jobs.length; i++) {
        if (SV.cancel) throw new Error('abort');
        progress(t('st_prep', { i: String(i + 1), n: String(jobs.length) }), 0);
        const j = jobs[i];
        if (j.whole) j.blob = await toPng(j.e.paint.cv);
        else {
          const cv = document.createElement('canvas');
          cv.width = j.r.w; cv.height = j.r.h;
          cv.getContext('2d').drawImage(j.e.paint.cv, j.r.x, j.r.y, j.r.w, j.r.h, 0, 0, j.r.w, j.r.h);
          j.blob = await toPng(cv);
        }
        if (!j.blob) throw new Error('png');
      }
      const total = jobs.reduce((a, j) => a + j.blob.size, 0);
      let done = 0;
      const show = (loaded) => progress(t('st_up', { p: String(Math.round(100 * (done + loaded) / Math.max(1, total))), a: mb(done + loaded), b: mb(total) }), (done + loaded) / Math.max(1, total));
      for (const j of jobs) {
        if (SV.cancel) throw new Error('abort');
        show(0);
        const base = `${store.url}/t${list.indexOf(j.e)}.png?n=${list.length}`;
        let st = await put(j.whole ? base : `${base}&x=${j.r.x}&y=${j.r.y}&tw=${j.e.w}&th=${j.e.h}`, j.blob, show);
        if (st === 409 && !j.whole) {                         // too many patches on the server: the whole map instead
          j.whole = true; j.blob = await toPng(j.e.paint.cv);
          st = await put(base, j.blob, show);
        }
        if (st < 200 || st >= 300) throw new Error(st === 413 ? t('st_big') : String(st));
        done += j.blob.size;
        j.e.paint.saved = true;
        j.e.paint.patches = j.whole ? 0 : (j.e.paint.patches || 0) + 1;
        j.sent = true;
      }
    } catch (err) { fail = (err && err.message) || 'error'; }
    // what did not go up is unsaved again
    for (const e of todo) {
      const left = jobs.some((j) => j.e === e && !j.sent);
      if (left) { for (const r of e.paint.sending.rects) mark(e, r.x0, r.y0, r.x1 - r.x0, r.y1 - r.y0); if (!e.paint.sending.rects.length) e.paint.changed = true; }
      delete e.paint.sending;
    }
    SV.busy = false; SV.xhr = null;
    progEl.hidden = true; cancelBtn.hidden = true;
    if (fail === 'abort') { setStatus('dirty'); toast(t('st_cancel'), 3600); }
    else if (fail) setStatus('err', fail);
    else setStatus(anyChanged() ? 'dirty' : 'saved');
  }
  saveBtn.onclick = () => saveNow();
  resetBtn.onclick = async () => {
    if (Date.now() - SV.sure > 6000) { SV.sure = Date.now(); resetBtn.textContent = t('reset_sure'); return; }
    resetBtn.disabled = true;
    clearTimeout(SV.timer);
    try {
      const r = await fetch(store.url, { method: 'DELETE', credentials: 'same-origin' });
      if (r.ok) { location.reload(); return; }
    } catch (err) { /* below */ }
    resetBtn.disabled = false;
    setStatus('err');
  };

  // ---------------------------------------------------------------- strokes
  function beginStroke() { S.stroke = { tiles: [], seen: new Set(), last: null, off: null }; }
  function endStroke() {
    const st = S.stroke;
    S.stroke = null;
    flush();
    if (!st || !st.tiles.length) return;
    S.undo.push(st.tiles);
    if (S.undo.length > UNDO_MAX) S.undo.shift();
    S.redo = [];
    syncUndo();
    saveSoon();
  }
  function swap(from, to) {                                 // undo / redo: put the saved tiles back, keep what they replace
    const tiles = from.pop();
    if (!tiles) { toast(t('nothing'), 1400); return; }
    const back = [];
    for (const tl of tiles) {
      if (!paints.has(tl.e)) continue;
      back.push({ e: tl.e, x: tl.x, y: tl.y, data: tl.e.paint.ctx.getImageData(tl.x, tl.y, tl.data.width, tl.data.height) });
      tl.e.paint.ctx.putImageData(tl.data, tl.x, tl.y);
      addDirty(tl.e, tl.x, tl.y, tl.data.width, tl.data.height);
    }
    to.push(back);
    flush();
    syncUndo();
    saveSoon();
  }
  const undo = () => swap(S.undo, S.redo), redo = () => swap(S.redo, S.undo);

  // the radius of the brush in UV at a point of the screen: how far the texture moves across the brush's radius
  function radiusAt(x, y, hit) {
    const r = S.size / 2;
    for (const [dx, dy] of [[r, 0], [-r, 0], [0, r], [0, -r]]) {
      const o = I.pickAt(x + dx, y + dy);
      if (!o || o.mat !== hit.mat) continue;
      const d = Math.hypot(o.u - hit.u, o.v - hit.v);
      if (d > 1e-5 && d < 0.2) { S.lastR = d; return d; }  // a jump means another UV island: not this one
    }
    return S.lastR;
  }
  function eyedrop(hit) {
    const set = sets.get(hit.mat);
    if (!set) return;
    const px = (e) => { const d = e.paint.ctx.getImageData(Math.min(e.w - 1, Math.floor(hit.u * e.w)), Math.min(e.h - 1, Math.floor(hit.v * e.h)), 1, 1).data; return d; };
    const h2 = (d) => `#${[d[0], d[1], d[2]].map((x) => x.toString(16).padStart(2, '0')).join('')}`;
    if (set.alb) S.color = h2(px(set.alb));
    if (set.emi) S.emi = h2(px(set.emi));
    if (set.rgh) S.rgh = px(set.rgh)[1] / 255;
    if (set.met) S.met = px(set.met)[2] / 255;
    if (set.ao) S.ao = px(set.ao)[0] / 255;
    syncValues();
    if (set.alb) showHud(S.color.toUpperCase(), S.color);
  }
  function strokeTo(hit, rUV) {                             // one point of a stroke, on the model or on the UV
    const st = S.stroke;
    if (S.tool === 'stamp') {
      if (!S.source || S.source.mat !== hit.mat) return;
      if (!st.off) st.off = { u: S.source.u - hit.u, v: S.source.v - hit.v };
      dab(hit.mat, hit.u, hit.v, rUV, st.off);
    } else dab(hit.mat, hit.u, hit.v, rUV, null);
  }

  // ---------------------------------------------------------------- the stamp across the surface
  // Alt+click keeps the picking targets of the whole view (which texel of which material every screen pixel shows).
  // A dab then walks the screen pixels under the brush: the pixel's footprint in the destination texture (from the
  // UV of its neighbours) is filled texel by texel, and every texel takes the colour of the point of the surface that
  // the kept view shows at the same place plus the stroke's offset. The source and the destination may lie on
  // different UV islands, materials and texel densities; a UV seam under the brush is followed on both sides; the
  // camera may turn after Alt+click. Tiles of 256 px are read once per dab and written back when it ends.
  const PT = 256, SEAM = 0.03;
  function reader(R) {
    const { w, h, uv, id, mats } = R;
    const at = (i, j) => ((h - 1 - j) * w + i) * 4;
    return {
      mat(i, j) { if (i < 0 || j < 0 || i >= w || j >= h) return null; const o = at(i, j); return (uv[o] | uv[o + 1] | uv[o + 2] | uv[o + 3]) ? (mats[id[o] - 1] || null) : null; },
      u(i, j) { const o = at(i, j); return (uv[o] * 256 + uv[o + 1]) / 65535; },
      v(i, j) { const o = at(i, j); return (uv[o + 2] * 256 + uv[o + 3]) / 65535; },
    };
  }
  // out = [du/dx, dv/dx, du/dy, dv/dy] per target pixel, from a neighbour on the same island; false at a lone pixel
  function deriv(R, i, j, mat, u0, v0, out) {
    let ok = 0;
    for (const sx of [1, -1]) {
      if (R.mat(i + sx, j) !== mat) continue;
      const a = (R.u(i + sx, j) - u0) * sx, b = (R.v(i + sx, j) - v0) * sx;
      if (Math.abs(a) + Math.abs(b) < SEAM) { out[0] = a; out[1] = b; ok |= 1; break; }
    }
    for (const sy of [1, -1]) {
      if (R.mat(i, j + sy) !== mat) continue;
      const a = (R.u(i, j + sy) - u0) * sy, b = (R.v(i, j + sy) - v0) * sy;
      if (Math.abs(a) + Math.abs(b) < SEAM) { out[2] = a; out[3] = b; ok |= 2; break; }
    }
    return ok === 3;
  }
  function tileCache() {
    const map = new Map();
    let last = null, lastKey = -1;
    return {
      map,
      get(e, tx, ty) {
        const key = paintId(e) * 4194304 + ty * 2048 + tx;
        if (key === lastKey) return last;
        let tl = map.get(key);
        if (!tl) {
          const x = tx * PT, y = ty * PT, w = Math.min(PT, e.w - x), h = Math.min(PT, e.h - y);
          tl = { e, x, y, w, h, img: e.paint.ctx.getImageData(x, y, w, h), dirty: false };
          map.set(key, tl);
        }
        last = tl; lastKey = key;
        return tl;
      },
    };
  }
  function sampleInto(cache, e, u, v, out) {                // bilinear, so a coarser source does not come out in blocks
    const x = Math.max(0, Math.min(e.w - 1, u * e.w - 0.5)), y = Math.max(0, Math.min(e.h - 1, v * e.h - 0.5));
    const x0 = Math.floor(x), y0 = Math.floor(y), x1 = Math.min(e.w - 1, x0 + 1), y1 = Math.min(e.h - 1, y0 + 1), fx = x - x0, fy = y - y0;
    const px = (X, Y) => { const tl = cache.get(e, Math.floor(X / PT), Math.floor(Y / PT)); return [tl.img.data, ((Y - tl.y) * tl.w + (X - tl.x)) * 4]; };
    const [a, ao] = px(x0, y0), [b, bo] = px(x1, y0), [c, co] = px(x0, y1), [d, dO] = px(x1, y1);
    for (let k = 0; k < 3; k++) out[k] = (a[ao + k] * (1 - fx) + b[bo + k] * fx) * (1 - fy) + (c[co + k] * (1 - fx) + d[dO + k] * fx) * fy;
  }
  // The seam tool's source: what the screen shows under the brush and around it, every enabled channel, blurred. A
  // texel then takes the blurred colour of its own place on the screen, so the two sides of a seam - other UV islands,
  // other textures, another texel density - run into each other.
  function blurred(D, RD, cache, R) {
    const w = D.w, h = D.h, n = w * h, val = {}, wt = {};
    const chans = ORDER.filter((ch) => S.ch[ch]);
    for (const ch of chans) { val[ch] = new Float32Array(n * 3); wt[ch] = new Float32Array(n); }
    for (let j = 0; j < h; j++) {
      for (let i = 0; i < w; i++) {
        const m = RD.mat(i, j), set = m && sets.get(m);
        if (!set) continue;
        const u = RD.u(i, j), v = RD.v(i, j), o = j * w + i;
        for (const ch of chans) {
          const e = set[ch];
          if (!e) continue;
          const X = Math.min(e.w - 1, Math.floor(u * e.w)), Y = Math.min(e.h - 1, Math.floor(v * e.h));
          const tl = cache.get(e, Math.floor(X / PT), Math.floor(Y / PT)), q = ((Y - tl.y) * tl.w + (X - tl.x)) * 4, d = tl.img.data, b = val[ch];
          b[o * 3] = d[q]; b[o * 3 + 1] = d[q + 1]; b[o * 3 + 2] = d[q + 2]; wt[ch][o] = 1;
        }
      }
    }
    const box = (src, comps, dst, horizontal) => {          // a running sum along rows, then along columns
      const lines = horizontal ? h : w, len = horizontal ? w : h, step = horizontal ? 1 : w, line = horizontal ? w : 1;
      for (let a = 0; a < lines; a++) {
        const base = a * line;
        for (let c = 0; c < comps; c++) {
          let sum = 0;
          for (let b = 0; b <= Math.min(R, len - 1); b++) sum += src[(base + b * step) * comps + c];
          for (let b = 0; b < len; b++) {
            dst[(base + b * step) * comps + c] = sum;
            const add = b + R + 1, sub = b - R;
            if (add < len) sum += src[(base + add * step) * comps + c];
            if (sub >= 0) sum -= src[(base + sub * step) * comps + c];
          }
        }
      }
    };
    const t3 = new Float32Array(n * 3), t1 = new Float32Array(n);
    for (const ch of chans) { box(val[ch], 3, t3, true); box(t3, 3, val[ch], false); box(wt[ch], 1, t1, true); box(t1, 1, wt[ch], false); }
    return {
      sample(ch, bx, by, out) {
        const b = val[ch];
        if (!b) return false;
        const o = Math.max(0, Math.min(h - 1, Math.floor(by))) * w + Math.max(0, Math.min(w - 1, Math.floor(bx))), W = wt[ch][o];
        if (!(W > 1e-3)) return false;
        out[0] = b[o * 3] / W; out[1] = b[o * 3 + 1] / W; out[2] = b[o * 3 + 2] / W;
        return true;
      },
    };
  }
  // x, y: the dab's centre, CSS pixels in the canvas; off: where the source lies from it, CSS pixels of the kept view
  function stampProj(x, y, off, smooth, fill) {
    const snap = smooth || fill ? null : S.source.snap, r = S.size / 2, dom = I.renderer.domElement;
    const k0 = dom.width / Math.max(1, dom.clientWidth);
    const pad = smooth ? Math.max(2, Math.min(16, Math.round(r * k0 * 0.3))) : 0, padC = pad / k0;
    const D = I.pickRect(x - r - 1 - padC, y - r - 1 - padC, 2 * (r + 1 + padC), 2 * (r + 1 + padC));
    if (!D) return;
    const k = D.k, ks = snap ? snap.k : k, cx = x * k - D.x0, cy = y * k - D.y0, rb = Math.max(0.5, r * k);
    const RD = reader(D), RS = snap ? reader(snap) : null, cache = tileCache(), plans = new Map();
    const blur = smooth ? blurred(D, RD, cache, pad) : null;
    const hardK = S.tool === 'pencil' ? 1 : S.hard / 100, alpha0 = S.opac / 100, dd = [0, 0, 0, 0], ds = [0, 0, 0, 0], tmp = [0, 0, 0];
    const planOf = (mat) => {                               // destination entry -> the channels it carries and their components
      if (plans.has(mat)) return plans.get(mat);
      const set = sets.get(mat), by = new Map();
      if (set) for (const ch of ORDER) { const e = set[ch]; if (e && S.ch[ch]) { if (!by.has(e)) by.set(e, []); by.get(e).push({ ch, comps: COMP[ch] }); } }
      const plan = [...by.entries()];
      plans.set(mat, plan);
      return plan;
    };
    for (let j = 0; j < D.h; j++) {
      for (let i = 0; i < D.w; i++) {
        const ex = i + 0.5 - cx, ey = j + 0.5 - cy;
        if (ex * ex + ey * ey > (rb + 1) * (rb + 1)) continue;
        const dm = RD.mat(i, j);
        if (!dm) continue;
        const plan = planOf(dm);
        if (!plan.length) continue;
        const u0 = RD.u(i, j), v0 = RD.v(i, j), lin = deriv(RD, i, j, dm, u0, v0, dd);
        for (const [de, items] of plan) {
          const Px = u0 * de.w, Py = v0 * de.h;
          let Ax = 0, Ay = 0, Bx = 0, By = 0, det = 0;
          if (lin) { Ax = dd[0] * de.w; Ay = dd[1] * de.h; Bx = dd[2] * de.w; By = dd[3] * de.h; det = Ax * By - Ay * Bx; }
          const one = !lin || Math.abs(det) < 1e-9;
          const hx = one ? 0 : 0.55 * (Math.abs(Ax) + Math.abs(Bx)), hy = one ? 0 : 0.55 * (Math.abs(Ay) + Math.abs(By));
          let tx0 = Math.floor(Px - hx), tx1 = Math.floor(Px + hx), ty0 = Math.floor(Py - hy), ty1 = Math.floor(Py + hy);
          if (tx1 - tx0 > 96) { tx0 = Math.floor(Px) - 48; tx1 = tx0 + 96; }
          if (ty1 - ty0 > 96) { ty0 = Math.floor(Py) - 48; ty1 = ty0 + 96; }
          for (let ty = Math.max(0, ty0); ty <= Math.min(de.h - 1, ty1); ty++) {
            for (let tx = Math.max(0, tx0); tx <= Math.min(de.w - 1, tx1); tx++) {
              let a = 0, b = 0;
              if (!one) {
                const qx = tx + 0.5 - Px, qy = ty + 0.5 - Py;
                a = (qx * By - qy * Bx) / det; b = (Ax * qy - Ay * qx) / det;
                if (a < -0.55 || a > 0.55 || b < -0.55 || b > 0.55) continue;
              }
              const dist = Math.hypot(ex + a, ey + b) / rb;
              if (dist > 1) continue;
              let al = alpha0;
              if (dist > hardK) { const q = (1 - dist) / Math.max(1e-4, 1 - hardK); al *= q * q * (3 - 2 * q); }
              if (al <= 0.003) continue;
              // the same place of the kept view, moved by the stroke's offset
              let sset = null, su = 0, sv = 0;
              if (!blur && !fill) {
                const sx = (D.x0 + i + 0.5 + a) / k * ks + off.x * ks, sy = (D.y0 + j + 0.5 + b) / k * ks + off.y * ks;
                const si = Math.floor(sx), sj = Math.floor(sy), sm = RS.mat(si, sj);
                if (!sm) continue;
                sset = sets.get(sm);
                if (!sset) continue;
                su = RS.u(si, sj); sv = RS.v(si, sj);
                if (deriv(RS, si, sj, sm, su, sv, ds)) { const fx = sx - si - 0.5, fy = sy - sj - 0.5; su += fx * ds[0] + fy * ds[2]; sv += fx * ds[1] + fy * ds[3]; }
              }
              const tl = cache.get(de, Math.floor(tx / PT), Math.floor(ty / PT));
              let wrote = false;
              const o = ((ty - tl.y) * tl.w + (tx - tl.x)) * 4, d = tl.img.data;
              for (const it of items) {
                const se = blur || fill ? null : sset[it.ch];
                if (fill ? false : blur ? !blur.sample(it.ch, i + 0.5 + a, j + 0.5 + b, tmp) : !se) continue;
                if (!wrote && !tl.dirty) { saveTiles(de, tl.x, tl.y, tl.w, tl.h); tl.dirty = true; }
                wrote = true;
                if (!blur && !fill) sampleInto(cache, se, su, sv, tmp);
                const col = fill ? fill[it.ch] : tmp;
                for (const c of it.comps) d[o + c] = d[o + c] + (col[c] - d[o + c]) * al;
              }
              if (wrote) d[o + 3] = 255;
            }
          }
        }
      }
    }
    let any = false;
    for (const tl of cache.map.values()) {
      if (!tl.dirty) continue;
      const e = tl.e;
      e.paint.ctx.putImageData(tl.img, tl.x, tl.y);
      mark(e, tl.x, tl.y, tl.w, tl.h);
      const src = new THREE.DataTexture(new Uint8Array(tl.img.data.buffer), tl.w, tl.h, THREE.RGBAFormat, THREE.UnsignedByteType);
      src.colorSpace = e.orig.colorSpace; src.flipY = false; src.generateMipmaps = false; src.needsUpdate = true;
      try { I.renderer.copyTextureToTexture(src, e.orig, null, new THREE.Vector2(tl.x, tl.y)); } catch (err) { e.orig.needsUpdate = true; }
      src.dispose();
      any = true;
    }
    if (any) { I.redraw(); S.dirtyUv = true; }
  }
  // one point of a stroke on the model: the stamp with a source taken on the model goes across the surface
  function paintAt(x, y, hit) {
    const st = S.stroke;
    if (S.tool === 'smooth') stampProj(x, y, null, true);
    else if (S.tool === 'stamp' && S.source && S.source.snap) {
      if (!st.offPx) st.offPx = { x: S.source.x - x, y: S.source.y - y };
      stampProj(x, y, st.offPx);
    } else if (S.tool === 'brush' || S.tool === 'pencil') stampProj(x, y, null, false, fillOf());
    else strokeTo(hit, radiusAt(x, y, hit));
  }
  function fillOf() {                                       // what the brush writes, channel by channel
    const g = (v) => { const q = Math.round(255 * v); return [q, q, q]; };
    return { alb: hex(S.color), emi: hex(S.emi), nrm: [128, 128, 255], met: g(S.met), rgh: g(S.rgh), ao: g(S.ao) };
  }

  // ---------------------------------------------------------------- the viewport
  const canvas = () => I.renderer.domElement;
  const local = (e) => { const r = canvas().getBoundingClientRect(); return [e.clientX - r.left, e.clientY - r.top]; };
  const cursor = el('div', { class: 't4-pt-cursor', hidden: true });
  function moveCursor(e, host) {
    const r = host.getBoundingClientRect(), s = stage.getBoundingClientRect();
    cursor.hidden = false;
    cursor.style.width = cursor.style.height = `${S.size}px`;
    cursor.style.left = `${e.clientX - s.left}px`; cursor.style.top = `${e.clientY - s.top}px`;
    S.cx = e.clientX - s.left; S.cy = e.clientY - s.top;
    S.ctrl = e.ctrlKey || e.metaKey;
    setAlt(e.altKey);
    void r;
  }
  // ---------------------------------------------------------------- fast controls, the way Photoshop has them
  // Alt held: the eyedropper (with the stamp: its source). Alt+wheel: size, Shift+wheel: hardness. Alt+right drag:
  // across = size, up/down = hardness. A small label by the cursor shows the value that changed.
  const hud = el('div', { class: 't4-pt-hud', hidden: true });
  let hudTimer = 0;
  function showHud(text, color) {
    hud.textContent = '';
    if (color) { const sw = el('i', {}); sw.style.background = color; hud.append(sw); }
    hud.append(text);
    hud.style.left = `${S.cx || 0}px`; hud.style.top = `${S.cy || 0}px`;
    hud.hidden = false;
    clearTimeout(hudTimer);
    hudTimer = setTimeout(() => { hud.hidden = true; }, 900);
  }
  const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, Math.round(v)));
  function setSize(v) { S.size = clamp(v, 2, 240); sizeRow.sync(); cursor.style.width = cursor.style.height = `${S.size}px`; showHud(`${S.size} px`); }
  function setHard(v) { S.hard = clamp(v, 0, 100); hardRow.sync(); showHud(`${t('hard')} ${S.hard}%`); }
  function setOpac(v) { S.opac = clamp(v, 1, 100); opacRow.sync(); showHud(`${t('opac')} ${S.opac}%`); }
  function setAlt(on) {
    if (!S.on) return;
    S.alt = !!on;
    cursor.classList.toggle('src', S.alt && S.tool === 'stamp');
    cursor.classList.toggle('pick', S.alt && S.tool !== 'stamp');
    cursor.classList.toggle('off', !!S.ctrl);
    canvas().style.cursor = S.ctrl ? 'grab' : S.tool === 'pick' || (S.alt && S.tool !== 'stamp') ? 'crosshair' : 'none';
  }
  function wheelAdjust(e) {
    const up = (e.deltaY || e.deltaX) < 0;
    if (e.altKey) setSize(up ? S.size * 1.12 + 1 : S.size / 1.12 - 1);
    else setHard(S.hard + (up ? 5 : -5));
  }
  function constrain(e) {                                   // the pointer as the stroke takes it
    const st = S.stroke;
    if (!st || !st.origin || !e.shiftKey) { if (st) st.axis = null; return e; }
    const dx = e.clientX - st.origin.x, dy = e.clientY - st.origin.y;
    if (!st.axis) {
      if (Math.hypot(dx, dy) < 6) return { clientX: st.origin.x, clientY: st.origin.y };
      st.axis = Math.abs(dx) >= Math.abs(dy) ? 'x' : 'y';
    }
    return st.axis === 'x' ? { clientX: e.clientX, clientY: st.origin.y } : { clientX: st.origin.x, clientY: e.clientY };
  }
  function startAdjust(e) { S.adjust = { x: e.clientX, y: e.clientY, size: S.size, hard: S.hard }; }
  function doAdjust(e) {
    const a = S.adjust, dx = e.clientX - a.x, dy = e.clientY - a.y;
    if (Math.abs(dx) >= Math.abs(dy)) setSize(a.size + dx * 0.6); else setHard(a.hard - dy * 0.5);
  }
  // The left button paints only when the press lands on the model. Beside the model it is the camera's, exactly as
  // outside the painter: the controls get their left button back for this one drag (this listener runs first).
  function orbit(on) {
    I.controls.mouseButtons.LEFT = on ? THREE.MOUSE.ROTATE : -1;
    I.controls.touches.ONE = on ? THREE.TOUCH.ROTATE : -1;
    S.orbiting = on;
    if (on) cursor.hidden = true;
  }
  function lineTo(x, y) {                                   // the stroke goes on from its last point to this one
    const st = S.stroke, [lx, ly] = st.last;
    const dist = Math.hypot(x - lx, y - ly), step = Math.max(1, S.size * 0.18), n = Math.max(1, Math.ceil(dist / step));
    for (let i = 1; i <= n; i++) {
      const px = lx + (x - lx) * i / n, py = ly + (y - ly) * i / n, hit = I.pickAt(px, py);
      if (hit) paintAt(px, py, hit);
    }
    st.last = [x, y];
    flush();
  }
  const capture = (e) => { try { canvas().setPointerCapture(e.pointerId); } catch (err) { /* not capturable */ } };
  function vpDown(e) {
    if (!S.on) return;
    if (e.button === 2 && e.altKey) { startAdjust(e); e.preventDefault(); e.stopImmediatePropagation(); capture(e); return; }
    if (e.button !== 0) { S.lastPt = null; return; }        // the camera is about to move: no straight line from the old point
    const [x, y] = local(e), hit = I.pickAt(x, y);
    if (!hit || e.ctrlKey || e.metaKey) { orbit(true); S.lastPt = null; return; }   // beside the model, or Ctrl held: the camera
    orbit(false);
    e.preventDefault(); e.stopPropagation();
    if (S.tool === 'pick' || (e.altKey && S.tool !== 'stamp')) { eyedrop(hit); S.picking = true; capture(e); return; }
    if (S.tool === 'stamp' && e.altKey) {                   // the source: the point and the whole view as it is now
      const c = canvas();
      S.source = { ...hit, x, y, snap: I.pickRect(0, 0, c.clientWidth, c.clientHeight) };
      toast(t('src_set'), 1200);
      return;
    }
    if (S.tool === 'stamp' && !S.source) { toast(t('src_need'), 2600); return; }
    beginStroke();
    S.stroke.origin = { x: e.clientX, y: e.clientY };
    if (e.shiftKey && S.lastPt) { S.stroke.last = S.lastPt; lineTo(x, y); }      // Shift+click: a straight line
    else { S.stroke.last = [x, y]; paintAt(x, y, hit); flush(); }
    capture(e);
  }
  function vpMove(e) {
    if (!S.on) return;
    if (S.adjust) { doAdjust(e); return; }
    if (S.orbiting) return;
    moveCursor(e, canvas());
    if (S.picking) { const [x, y] = local(e), hit = I.pickAt(x, y); if (hit) eyedrop(hit); return; }
    if (S.stroke && S.stroke.last) { const [x, y] = local(constrain(e)); lineTo(x, y); }
  }
  function vpUp() {
    S.adjust = null; S.picking = false;
    if (S.orbiting) orbit(false);
    if (S.stroke) { S.lastPt = S.stroke.last || null; endStroke(); }
  }
  function vpWheel(e) {
    if (!S.on) return;
    if (!(e.altKey || e.shiftKey)) { S.lastPt = null; return; }   // a plain wheel is the camera's zoom
    e.preventDefault(); e.stopImmediatePropagation();
    wheelAdjust(e);
  }

  // ---------------------------------------------------------------- the texture (UV) view
  const uvBox = el('aside', { class: 't4-pt-uv', hidden: true });
  const uvCv = el('canvas', { width: '1024', height: '1024' });
  const uvTabs = el('div', { class: 't4-pt-tabs' });
  const uvWireCb = el('input', { type: 'checkbox' });
  let uvWireCv = null, uvWireKey = '';
  uvBox.append(el('header', {}, uvTabs, el('label', {}, uvWireCb, ` ${t('uv_wire')}`)), uvCv);
  const uvMat = () => (S.uvMat && sets.has(S.uvMat) ? S.uvMat : (S.uvMat = sets.keys().next().value || null));
  const uvEntry = () => { const m = uvMat(), set = m && sets.get(m); return set ? (set[S.uvChan] || set.alb || Object.values(set)[0]) : null; };
  function drawUv() {
    S.dirtyUv = false;
    const e = uvEntry(), g = uvCv.getContext('2d'), W = uvCv.width, H = uvCv.height, v = S.uvView;
    g.fillStyle = '#0b0d11'; g.fillRect(0, 0, W, H);
    if (!e) return;
    g.imageSmoothingEnabled = v.s < 3;
    g.drawImage(e.paint.cv, v.x * e.w, v.y * e.h, e.w / v.s, e.h / v.s, 0, 0, W, H);
    if (S.uvWire) {
      const key = `${v.s.toFixed(3)}:${v.x.toFixed(4)}:${v.y.toFixed(4)}:${paintId(e)}`;
      if (!uvWireCv || uvWireKey !== key) { uvWireKey = key; uvWireCv = wireOverlay(W, H); }
      g.drawImage(uvWireCv, 0, 0);
    }
    if (S.source && S.tool === 'stamp' && S.source.mat === uvMat()) {
      const sx = (S.source.u - v.x) * v.s * W, sy = (S.source.v - v.y) * v.s * H;
      g.strokeStyle = '#7cf2c9'; g.lineWidth = 2; g.beginPath(); g.moveTo(sx - 9, sy); g.lineTo(sx + 9, sy); g.moveTo(sx, sy - 9); g.lineTo(sx, sy + 9); g.stroke();
    }
  }
  function wireOverlay(W, H) {                             // the UV triangles of the material in view, drawn once per view
    const cv = document.createElement('canvas'); cv.width = W; cv.height = H;
    const g = cv.getContext('2d'), v = S.uvView, m = uvMat();
    g.strokeStyle = 'rgba(124,242,201,.28)'; g.lineWidth = 0.7; g.beginPath();
    let budget = 400000;
    for (const mesh of I.meshes) {
      const mats = mesh.userData.t4mats || [], geo = mesh.geometry, uv = geo.attributes.uv, idx = geo.index;
      if (!uv) continue;
      const groups = geo.groups && geo.groups.length ? geo.groups : [{ start: 0, count: idx ? idx.count : uv.count, materialIndex: 0 }];
      for (const gr of groups) {
        if ((mats[gr.materialIndex] || mats[0]) !== m) continue;
        const end = Math.min(gr.start + gr.count, idx ? idx.count : uv.count);
        for (let i = gr.start; i + 2 < end && budget > 0; i += 3, budget--) {
          const a = idx ? idx.getX(i) : i, b = idx ? idx.getX(i + 1) : i + 1, c = idx ? idx.getX(i + 2) : i + 2;
          const X = (k) => ((uv.getX(k) - Math.floor(uv.getX(k))) - v.x) * v.s * W, Y = (k) => ((uv.getY(k) - Math.floor(uv.getY(k))) - v.y) * v.s * H;
          const ax = X(a), ay = Y(a), bx = X(b), by = Y(b), cx = X(c), cy = Y(c);
          if (Math.max(ax, bx, cx) < 0 || Math.min(ax, bx, cx) > W || Math.max(ay, by, cy) < 0 || Math.min(ay, by, cy) > H) continue;
          g.moveTo(ax, ay); g.lineTo(bx, by); g.lineTo(cx, cy); g.lineTo(ax, ay);
        }
      }
    }
    g.stroke();
    return cv;
  }
  const uvPoint = (e) => { const r = uvCv.getBoundingClientRect(), v = S.uvView; return { u: v.x + ((e.clientX - r.left) / r.width) / v.s, v: v.y + ((e.clientY - r.top) / r.height) / v.s, k: r.width }; };
  let uvPan = null;
  uvCv.addEventListener('pointerdown', (e) => {
    if (e.button === 2 && e.altKey) { startAdjust(e); uvCv.setPointerCapture(e.pointerId); e.preventDefault(); return; }
    if (e.button === 2 || e.button === 1) { uvPan = { x: e.clientX, y: e.clientY, vx: S.uvView.x, vy: S.uvView.y }; uvCv.setPointerCapture(e.pointerId); e.preventDefault(); return; }
    if (e.button !== 0) return;
    const p = uvPoint(e), m = uvMat();
    if (!m || p.u < 0 || p.v < 0 || p.u > 1 || p.v > 1) return;
    const hit = { u: p.u, v: p.v, mat: m };
    if (S.tool === 'pick' || (e.altKey && S.tool !== 'stamp')) { eyedrop(hit); return; }
    if (S.tool === 'stamp' && e.altKey) { S.source = hit; toast(t('src_set'), 1200); S.dirtyUv = true; return; }
    if (S.tool === 'stamp' && !S.source) { toast(t('src_need'), 2600); return; }
    if (S.tool === 'smooth') { toast(t('smooth_model'), 3200); return; }
    beginStroke();
    S.stroke.uv = true; S.stroke.origin = { x: e.clientX, y: e.clientY };
    const rUV = (S.size / 2) / p.k / S.uvView.s, from = e.shiftKey && S.lastUvPt && S.lastUvPt.mat === m ? S.lastUvPt : null;
    if (from) {                                             // Shift+click: a straight line from the last point
      const n = Math.max(1, Math.ceil(Math.hypot(p.u - from.u, p.v - from.v) / Math.max(1e-5, rUV * 0.36)));
      for (let i = 1; i <= n; i++) strokeTo({ u: from.u + (p.u - from.u) * i / n, v: from.v + (p.v - from.v) * i / n, mat: m }, rUV);
    } else strokeTo(hit, rUV);
    S.stroke.lastUv = hit;
    flush();
    uvCv.setPointerCapture(e.pointerId);
  });
  uvCv.addEventListener('pointermove', (e) => {
    moveCursor(e, uvCv);
    if (S.adjust) { doAdjust(e); return; }
    if (uvPan) {
      const r = uvCv.getBoundingClientRect(), v = S.uvView;
      v.x = uvPan.vx - (e.clientX - uvPan.x) / r.width / v.s; v.y = uvPan.vy - (e.clientY - uvPan.y) / r.height / v.s;
      clampView(); S.dirtyUv = true; return;
    }
    const st = S.stroke;
    if (!st || !st.uv) return;
    const p = uvPoint(constrain(e)), a = st.lastUv, rUV = (S.size / 2) / p.k / S.uvView.s;
    const n = Math.max(1, Math.ceil(Math.hypot(p.u - a.u, p.v - a.v) / Math.max(1e-5, rUV * 0.36)));
    for (let i = 1; i <= n; i++) strokeTo({ u: a.u + (p.u - a.u) * i / n, v: a.v + (p.v - a.v) * i / n, mat: a.mat }, rUV);
    st.lastUv = { u: p.u, v: p.v, mat: a.mat };
    flush();
  });
  for (const ev of ['pointerup', 'pointercancel']) uvCv.addEventListener(ev, () => { uvPan = null; S.adjust = null; if (S.stroke && S.stroke.uv) { S.lastUvPt = S.stroke.lastUv || null; endStroke(); } });
  uvCv.addEventListener('contextmenu', (e) => e.preventDefault());
  uvCv.addEventListener('pointerleave', () => { cursor.hidden = true; });
  function clampView() { const v = S.uvView, m = 1 - 1 / v.s; v.x = Math.max(0, Math.min(m, v.x)); v.y = Math.max(0, Math.min(m, v.y)); }
  uvCv.addEventListener('wheel', (e) => {
    e.preventDefault();
    if (e.altKey || e.shiftKey) { wheelAdjust(e); return; }
    const r = uvCv.getBoundingClientRect(), v = S.uvView, fx = (e.clientX - r.left) / r.width, fy = (e.clientY - r.top) / r.height;
    const u = v.x + fx / v.s, w = v.y + fy / v.s;
    v.s = Math.max(1, Math.min(32, v.s * (e.deltaY < 0 ? 1.2 : 1 / 1.2)));
    v.x = u - fx / v.s; v.y = w - fy / v.s;
    clampView(); S.dirtyUv = true;
  }, { passive: false });
  uvWireCb.onchange = () => { S.uvWire = uvWireCb.checked; S.dirtyUv = true; };
  function syncTabs() {
    uvTabs.textContent = '';
    const set = sets.get(uvMat()) || {};
    for (const ch of ORDER) {
      if (!set[ch]) continue;
      const b = el('button', { type: 'button', class: S.uvChan === ch ? 'on' : '', title: t(`ch_${ch}`).split('\n')[0] });
      b.innerHTML = svg(ch);
      b.onclick = () => { S.uvChan = ch; syncTabs(); S.dirtyUv = true; };
      uvTabs.append(b);
    }
    if (sets.size > 1) {                                    // several materials: which one the texture view shows
      const sel = el('select', {});
      [...sets.keys()].forEach((m, i) => sel.append(el('option', { value: String(i), selected: m === uvMat() }, m.name || `#${i + 1}`)));
      sel.onchange = () => { S.uvMat = [...sets.keys()][Number(sel.value)]; syncTabs(); S.dirtyUv = true; };
      uvTabs.append(sel);
    }
  }

  // ---------------------------------------------------------------- the panel
  const panel = el('section', { class: 't4-pt', hidden: true, 'aria-label': 'Texture Painter' });
  const toolBtns = {}, chBtns = {};
  const range = (key, min, max, tipKey) => {
    const out = el('span', {}, String(S[key]));
    const inp = el('input', { type: 'range', min: String(min), max: String(max), step: '1', value: String(S[key]) });
    inp.oninput = () => { S[key] = Number(inp.value); out.textContent = String(S[key]); };
    const row = el('label', { class: 't4-pt-range', title: tipKey ? t(tipKey) : '' }, el('i', {}, t(key)), inp, out);
    row.sync = () => { inp.value = String(S[key]); out.textContent = String(S[key]); };
    return row;
  };
  const sizeRow = range('size', 2, 240, 'size_tip'), hardRow = range('hard', 0, 100), opacRow = range('opac', 1, 100);
  const colorInp = el('input', { type: 'color', value: S.color }), emiInp = el('input', { type: 'color', value: S.emi });
  colorInp.oninput = () => { S.color = colorInp.value; }; emiInp.oninput = () => { S.emi = emiInp.value; };
  const valueRows = {};
  const valueRow = (ch) => {
    const out = el('span', {}, S[ch].toFixed(2));
    const inp = el('input', { type: 'range', min: '0', max: '1', step: '0.01', value: String(S[ch]) });
    inp.oninput = () => { S[ch] = Number(inp.value); out.textContent = S[ch].toFixed(2); };
    valueRows[ch] = () => { inp.value = String(S[ch]); out.textContent = S[ch].toFixed(2); };
    return el('span', { class: 't4-pt-val' }, inp, out);
  };
  const undoBtn = el('button', { type: 'button', class: 't4-pt-ic', title: t('undo'), onclick: undo });
  const redoBtn = el('button', { type: 'button', class: 't4-pt-ic', title: t('redo'), onclick: redo });
  const uvBtn = el('button', { type: 'button', class: 't4-pt-ic wide', title: t('uv_tip'), onclick: () => setUv(!S.uvOpen) });
  undoBtn.innerHTML = svg('undo'); redoBtn.innerHTML = svg('redo'); uvBtn.innerHTML = `${svg('uv')}<span>${t('uv')}</span>`;
  function syncUndo() { undoBtn.disabled = !S.undo.length; redoBtn.disabled = !S.redo.length; }
  function syncValues() { colorInp.value = S.color; emiInp.value = S.emi; for (const f of Object.values(valueRows)) f(); }
  function setTool(k) {
    S.tool = k;
    for (const [id, b] of Object.entries(toolBtns)) b.classList.toggle('on', id === k);
    hardRow.classList.toggle('off', k === 'pencil');
    canvas().style.cursor = k === 'pick' ? 'crosshair' : 'none';
    S.dirtyUv = true;
  }
  function setUv(on) {
    S.uvOpen = !!on;
    uvBox.hidden = !S.uvOpen;
    uvBtn.classList.toggle('on', S.uvOpen);
    stage.classList.toggle('t4-pt-uvopen', S.uvOpen);
    if (S.uvOpen) { syncTabs(); S.dirtyUv = true; }
  }
  function buildPanel() {
    panel.textContent = '';
    const tools = el('div', { class: 't4-pt-tools' });
    for (const k of ['brush', 'pencil', 'stamp', 'smooth', 'pick']) {
      const b = el('button', { type: 'button', title: t(k), onclick: () => setTool(k) });
      b.innerHTML = svg(k);
      toolBtns[k] = b; tools.append(b);
    }
    const chans = el('div', { class: 't4-pt-chs' });
    const has = (ch) => [...sets.values()].some((s) => s[ch]);
    for (const ch of ORDER) {
      const exists = has(ch);
      const b = el('button', { type: 'button', class: `t4-pt-ch${S.ch[ch] && exists ? ' on' : ''}`, disabled: !exists,
        title: exists ? t(`ch_${ch}`) : t('ch_none', { c: t(`ch_${ch}`).split('\n')[0] }) });
      b.innerHTML = svg(ch);
      b.onclick = () => { S.ch[ch] = !S.ch[ch]; b.classList.toggle('on', S.ch[ch]); };
      chBtns[ch] = b;
      const val = ch === 'alb' ? colorInp : ch === 'emi' ? emiInp : ch === 'nrm' ? el('span', { class: 't4-pt-flat' }, '128 · 128 · 255') : valueRow(ch);
      chans.append(el('div', { class: `t4-pt-chrow${exists ? '' : ' na'}` }, b, el('b', {}, t(`ch_${ch}`).split('\n')[0]), val));
    }
    // which channel the model shows: the whole material, or one channel as an image (paint straight on the normal map)
    const show = el('div', { class: 't4-pt-show' }, el('span', {}, t('show')));
    const showBtns = el('div', { class: 't4-pt-tabs' });
    const syncShow = () => { for (const b of showBtns.children) b.classList.toggle('on', (b.dataset.ch || null) === (viewer.channelView || null)); };
    for (const ch of [null, ...ORDER.filter(has)]) {
      const name = ch ? t(`ch_${ch}`).split('\n')[0] : '';
      const b = el('button', { type: 'button', title: ch ? t('show_ch', { c: name }) : t('show_all') });
      if (ch) b.dataset.ch = ch;
      b.innerHTML = svg(ch || 'all');
      b.onclick = () => { viewer.setChannelView(ch); syncShow(); };
      showBtns.append(b);
    }
    show.append(showBtns);
    syncShow();
    const save = el('button', { type: 'button', class: 't4-btn', title: t('save_tip'), onclick: download });
    save.innerHTML = `${svg('save')}<span>${t('save')}</span>`;
    panel.append(
      el('header', {}, el('b', {}, t('title')), el('button', { class: 't4-x', type: 'button', title: t('close'), onclick: close }, '×')),
      tools, sizeRow, hardRow, opacRow,
      el('p', { class: 't4-pt-h' }, t('channels')), chans, show,
      el('div', { class: 't4-pt-acts' }, undoBtn, redoBtn, uvBtn),
      saveBtn, save, statusEl, progEl, cancelBtn, resetBtn, el('p', { class: 't4-pt-hint' }, t('hint')));
    setTool(S.tool); syncUndo(); syncValues();
    setStatus(!canSave() ? 'guest' : anyChanged() ? 'dirty' : hasSaved() ? 'saved' : 'idle');
  }
  async function download() {                               // every edited map as a PNG, named after its channels
    if (store && store.gate && !(await store.gate('download'))) return;   // the plan; the page shows the offer
    if (canSave()) saveNow(true);                           // the export also keeps the textures in the task
    let i = 0;
    for (const e of paints) {
      const chans = ORDER.filter((ch) => [...sets.values()].some((s) => s[ch] === e)).join('-') || `texture${i}`;
      const n = i++;
      e.paint.cv.toBlob((blob) => {
        if (!blob) return;
        const a = el('a', { href: URL.createObjectURL(blob), download: `autorig-${chans}.png`, hidden: true });
        document.body.appendChild(a); a.click();
        setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 4000);
      }, 'image/png');
      void n;
    }
  }

  // ---------------------------------------------------------------- keys, frame, open and close
  function onKey(e) {
    if (!S.on) return;
    const tag = (e.target && e.target.tagName || '').toLowerCase();
    if (tag === 'input' && e.target.type !== 'range' && e.target.type !== 'checkbox' && e.target.type !== 'color') return;
    if (e.key === 'Alt') { e.preventDefault(); setAlt(true); return; }   // no browser menu; the cursor turns into the eyedropper
    if (e.key === 'Control' || e.key === 'Meta') { S.ctrl = true; setAlt(S.alt); return; }   // the camera's hand
    const k = e.key.toLowerCase();
    let used = true;
    if ((e.ctrlKey || e.metaKey) && (k === 's' || k === 'ы')) saveNow();
    else if ((e.ctrlKey || e.metaKey) && k === 'z') { if (e.shiftKey) redo(); else undo(); }
    else if ((e.ctrlKey || e.metaKey) && k === 'y') redo();
    else if (e.ctrlKey || e.metaKey || e.altKey) used = false;
    else if (k === 'b' || k === 'и') setTool('brush');
    else if (k === 'p' || k === 'з') setTool('pencil');
    else if (k === 's' || k === 'ы') setTool('stamp');
    else if (k === 'i' || k === 'ш') setTool('pick');
    else if (k === 'r' || k === 'к') setTool('smooth');
    else if (k === 'u' || k === 'г') setUv(!S.uvOpen);
    else if (e.shiftKey && (e.key === '{' || e.key === '[' || k === 'х')) setHard(S.hard - 25);
    else if (e.shiftKey && (e.key === '}' || e.key === ']' || k === 'ъ')) setHard(S.hard + 25);
    else if (e.key === '[' || k === 'х') setSize(S.size / 1.15 - 1);
    else if (e.key === ']' || k === 'ъ') setSize(S.size * 1.15 + 1);
    else if (/^[0-9]$/.test(e.key)) setOpac(e.key === '0' ? 100 : Number(e.key) * 10);
    else if (e.key === 'Escape') close();
    else used = false;
    if (used) { e.preventDefault(); e.stopImmediatePropagation(); }
    else if (!e.ctrlKey && !e.metaKey && k.length === 1) e.stopImmediatePropagation();   // the page's own one-letter keys rest while painting
  }
  function onKeyUp(e) {
    if (!S.on) return;
    if (e.key === 'Alt') { e.preventDefault(); setAlt(false); }
    if (e.key === 'Control' || e.key === 'Meta') { S.ctrl = false; setAlt(S.alt); }
  }
  const onBlur = () => { S.alt = false; S.ctrl = false; S.adjust = null; S.picking = false; };
  let raf = 0;
  function tick() { raf = requestAnimationFrame(tick); if (S.uvOpen && S.dirtyUv) drawUv(); }
  function open() {
    if (S.on) return true;
    I = viewer.internals;
    viewer.skip();
    if (viewer.tex.sizes.length) viewer.setTexSize(viewer.tex.native);   // paint on the model's own maps, at their full size
    if (!prepare()) { toast(t('no_tex'), 3200); return false; }
    S.prev = { rest: viewer.rest, left: I.controls.mouseButtons.LEFT, one: I.controls.touches.ONE };
    viewer.setRest(true);                                   // a still model: the texel under the cursor does not move
    I.controls.mouseButtons.LEFT = -1; I.controls.touches.ONE = -1;   // the left button and one finger paint; right button turns
    I.invalidatePick();
    S.on = true;
    buildPanel();
    panel.hidden = false;
    stage.classList.add('t4-painting');
    const c = canvas();
    c.addEventListener('pointerdown', vpDown, true); c.addEventListener('pointermove', vpMove);
    c.addEventListener('pointerup', vpUp); c.addEventListener('pointercancel', vpUp);
    c.addEventListener('pointerleave', hideCursor);
    c.addEventListener('wheel', vpWheel, { capture: true, passive: false });
    addEventListener('keydown', onKey, true); addEventListener('keyup', onKeyUp, true); addEventListener('blur', onBlur);
    raf = requestAnimationFrame(tick);
    if (onState) onState(true);
    return true;
  }
  const hideCursor = () => { cursor.hidden = true; };
  function close() {
    if (!S.on) return;
    if (S.stroke) endStroke();
    if (canSave() && anyChanged()) toast(t('st_dirty'), 4200);   // the edits stay on the model until the page is left
    S.on = false;
    cancelAnimationFrame(raf);
    const c = canvas();
    c.removeEventListener('pointerdown', vpDown, true); c.removeEventListener('pointermove', vpMove);
    c.removeEventListener('pointerup', vpUp); c.removeEventListener('pointercancel', vpUp);
    c.removeEventListener('pointerleave', hideCursor);
    c.removeEventListener('wheel', vpWheel, { capture: true });
    removeEventListener('keydown', onKey, true); removeEventListener('keyup', onKeyUp, true); removeEventListener('blur', onBlur);
    S.lastPt = null; S.lastUvPt = null; hud.hidden = true;
    c.style.cursor = '';
    I.controls.mouseButtons.LEFT = S.prev.left; I.controls.touches.ONE = S.prev.one;
    if (!S.prev.rest) viewer.setRest(false);
    viewer.setChannelView(null);                            // the shaded model again
    release();
    setUv(false);
    panel.hidden = true; cursor.hidden = true;
    stage.classList.remove('t4-painting');
    if (onState) onState(false);
  }
  stage.append(panel, uvBox, cursor, hud);
  return { open, close, toggle() { return S.on ? (close(), false) : open(); }, get active() { return S.on; }, tip: t('btn_tip'), title: t('title') };
}
