// AutoRig task page (2026-11-10): one screen - the model, its state, its clips, its downloads.
// Server contract (unchanged): GET /api/task/<id>/v3-view, /downloads-v3 (+ custom export, unlock), /auth/me,
// POST /api/task/create, /api/generate/from-image, /api/task/<id>/purchase-intent, window.autorigFunnel.
import { createViewer } from './viewer.js?v=a243a83393';
import { T4 } from './i18n.js?v=4b2d452ddd';
import { createPainter, painterText, loadSavedPaint } from './paint.js?v=534129e4ea';

const $ = (id) => document.getElementById(id);
const params = new URLSearchParams(location.search);
const taskId = String(params.get('id') || '').trim().toLowerCase();
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const RUN = /^[0-9a-f]{20}$/;
const PREVIEW = /task4\.html$/.test(location.pathname);
const taskHref = (id) => (PREVIEW ? `${location.pathname}?id=${encodeURIComponent(id)}` : `/task?id=${encodeURIComponent(id)}`);

// The page language is the server's decision (profile, /ru/ url ...; English by default), never the browser's alone
const SRV_LANG = String((window.__AUTORIG_LANG__ && window.__AUTORIG_LANG__.lang) || '').toLowerCase();
const LANG = (() => {                                    // en | ru | zh | hi | fa: the URL prefix first, then the server's choice
  const m = /^\/(ru|zh|hi|fa)(\/|$)/.exec(location.pathname);
  const l = m ? m[1] : SRV_LANG;
  return ['ru', 'zh', 'hi', 'fa'].includes(l) ? l : 'en';
})();
const RU = LANG === 'ru';
const T = {
  queued: ['In queue', 'В очереди'], ahead: ['{n} ahead', 'впереди {n}'], next: ['next', 'следующая'],
  loading: ['Loading model', 'Загрузка модели'], ready: ['Rig ready', 'Риг готов'], failed: ['Processing failed', 'Не удалось обработать'],
  missing: ['Task not found', 'Задача не найдена'], rerig: ['Improving the rig', 'Улучшаем риг'], picture: ['Generating the 3D model from the picture', 'Генерация 3D-модели по картинке'],
  s_intake: ['Intake', 'Приём'], s_normalization: ['Normalizing', 'Нормализация'], s_dispatch: ['Queuing', 'Постановка в очередь'],
  s_queued: ['In queue', 'В очереди'], s_starting: ['Starting', 'Запуск'], s_source: ['Reading the model', 'Чтение модели'],
  s_analysis: ['Analysing: category and parts', 'Анализ: категория и части'], s_rig: ['Rigging: bones and weights', 'Риг: кости и веса'],
  s_retarget: ['Animations', 'Анимации'], s_qa: ['Quality check', 'Проверка качества'], s_publish: ['Publishing', 'Публикация'],
  s_generation: ['Generating the model', 'Генерация модели'], s_running: ['Processing', 'Обработка'],
  finishing: ['Final steps: full rig, parts and checks', 'Последние шаги: полный риг, части и проверки'],
  rig_loading: ['The rig is ready, loading it', 'Риг готов, загружаем его'],
  s_wrapup: ['Final assembly: hair, cloth and gear chains, last check', 'Финальная сборка: цепочки волос, одежды и снаряжения, последняя проверка'],
  l_studio: ['Studio', 'Студия'], l_game: ['Game', 'Игра'], l_toon: ['Toon', 'Тун'], l_flat: ['Flat', 'Без света'], l_night: ['Night', 'Ночь'],
  m_pbr: ['Textured', 'Текстуры'], m_clay: ['Clay', 'Глина'], m_weights: ['Weights', 'Веса'], m_bones: ['Bones', 'Кости'],
  replay: ['Replay the rig build', 'Повторить сборку рига'], reset: ['Reset the view\nThe camera returns to the front of the model.\n⌨ R', 'Сбросить вид\nКамера возвращается к модели спереди.\n⌨ R'],
  b_new: ['New', 'Новая'], b_share: ['Share', 'Ссылка'], b_download: ['Download', 'Скачать'], signin: ['Sign in', 'Войти'],
  copied: ['Link copied', 'Ссылка скопирована'], uploading: ['Uploading…', 'Загрузка…'],
  pick: ['Pick a 3D model (GLB, FBX, OBJ, ZIP) or a picture', 'Выберите 3D-модель (GLB, FBX, OBJ, ZIP) или картинку'],
  dl_title: ['Download', 'Скачать'], dl_classic: ['Open the download page', 'Открыть страницу скачивания'], dl_notready: ['The rig is not ready yet.', 'Риг ещё не готов.'],
  dl_anim: ['With animations', 'С анимациями'], dl_mixamo: ['Mixamo bone names', 'Имена костей Mixamo'],
  dl_tex: ['Textures inside the file', 'Текстуры внутри файла'],
  dl_tex_hint: ['FBX and BLEND carry the textures inside the file. Untick to get a ZIP: the file plus a “textures” folder. GLB always has them inside.', 'FBX и BLEND содержат текстуры внутри файла. Снимите галочку, чтобы получить ZIP: файл и папку «textures» рядом. В GLB текстуры всегда внутри.'],
  dl_signin: ['Sign in to download', 'Войдите, чтобы скачать'], dl_signin_go: ['Sign in with Google', 'Войти через Google'],
  dl_notowner: ['Only the owner of this task can download it. Upload your own model — it takes a few minutes.', 'Скачать может только владелец задачи. Загрузите свою модель — это несколько минут.'],
  dl_sub: ['Unlimited downloads', 'Безлимитные скачивания'], dl_month: ['/ month', '/ месяц'],
  dl_pack: ['{n} tasks', '{n} задач'], dl_unlock: ['Unlock this task · {n} credits', 'Открыть эту задачу · {n} кредитов'],
  dl_wait: ['Waiting for the payment… the download starts by itself.', 'Ждём оплату… скачивание начнётся само.'],
  dl_queued: ['In the export queue', 'В очереди экспорта'], dl_running: ['Exporting', 'Экспорт'], dl_ready: ['Done', 'Готово'],
  dl_failed: ['Export failed. Try again.', 'Экспорт не удался. Повторите.'], dl_offline: ['Exporters are busy, this can take a few minutes.', 'Экспортёры заняты, это может занять несколько минут.'],
  pt_pay: ['Saving and downloading painted textures needs a plan.', 'Для сохранения и скачивания текстур из пейнтера нужен тариф.'],
  dl_free: ['Viewing is free. Downloads need a plan.', 'Просмотр бесплатный. Для скачивания нужен тариф.'],
  stats: ['{v} verts · {t} tris · {b} bones', '{v} вершин · {t} треуг. · {b} костей'],
  b_private: ['Make private\nOnly you will see the model.', 'Сделать приватной\nМодель будете видеть только вы.'], b_public: ['Private\nClick: make it public again.', 'Приватная\nКлик: снова сделать публичной.'], b_delete: ['Delete the model\nFiles, pages and previews are erased.', 'Удалить модель\nФайлы, страницы и превью будут стёрты.'],
  own_title: ['Private mode and deleting', 'Приватность и удаление'],
  own_sub: ['Private mode and deleting models are available with the subscription.', 'Приватный режим и удаление моделей доступны только по подписке.'],
  own_public: ['Without it a model stays public: it is shown in the gallery and opens by its link.', 'Без подписки модель остаётся публичной: она видна в галерее и открывается по ссылке.'],
  own_plan: ['Subscription', 'Подписка'], own_wait: ['Waiting for the payment… then the button works.', 'Ждём оплату… после неё кнопка заработает.'],
  now_private: ['Private: only you can see it', 'Приватная: видите только вы'], now_public: ['Public: in the gallery', 'Публичная: видна в галерее'],
  del_ask: ['Delete this model for good? Its files, pages and previews are erased.', 'Удалить модель навсегда? Файлы, страницы и превью будут стёрты.'],
  del_yes: ['Delete for good', 'Удалить навсегда'], del_no: ['Cancel', 'Отмена'], del_undo: ['Undo', 'Вернуть'],
  del_wait: ['Deleting… {n}', 'Удаляем… {n}'], del_busy: ['The model is still being processed.', 'Модель ещё обрабатывается.'],
  lib_title: ['Animation library', 'Библиотека анимаций'], lib_btn: ['Library', 'Библиотека'],
  lib_search: ['Search: walk, dance, punch…', 'Поиск: ходьба, танец, удар…'], lib_empty: ['Nothing found', 'Ничего не найдено'],
  lib_hint: ['Click a clip: it plays on your model at once.', 'Нажмите на клип — он сразу проиграется на вашей модели.'],
  lib_count: ['{n} clips', 'Клипов: {n}'], lib_head: ['Head tilt', 'Наклон головы'], lib_elbows: ['Elbows', 'Локти'],
  lib_speed: ['Speed', 'Скорость'], lib_mirror: ['Mirror', 'Зеркало'], lib_reset: ['Reset', 'Сбросить'],
  lib_add: ['Add to the model', 'Добавить в модель'], lib_added: ['Added: it is now in the downloads', 'Добавлено: клип попадёт в скачивание'],
  lib_owner: ['Only the owner of the task can add clips to the model.', 'Добавлять клипы в модель может только владелец задачи.'],
  lib_inplace: ['In place', 'На месте'], lib_keys: ['↑ ↓ ← → step through the clips', '↑ ↓ ← → — листать клипы'],
  lib_prev: ['Previous clip', 'Предыдущий клип'], lib_next: ['Next clip', 'Следующий клип'],
  lib_err: ['Could not load the clip, try again', 'Не удалось загрузить клип, повторите'],
  save_err: ['Could not save, try again', 'Не удалось сохранить, повторите'],
  sh_full_pbr: ['Full PBR', 'Full PBR'], sh_pbr: ['PBR', 'PBR'], sh_albedo: ['Albedo', 'Albedo'], sh_unlit: ['Unlit', 'Unlit'],
  sh_vertex: ['Vertex color', 'Цвет вершин'], sh_flat: ['No textures', 'Без текстур'], sh_none: ['Material', 'Материал'],
  sh_tip: ['Shader: {s}\nThe model with its own material.\nA second click resets the channels and the texture size.\n⌨ 1',
    'Шейдер: {s}\nМодель с её материалом.\nПовторный клик сбрасывает каналы и размер текстур.\n⌨ 1'],
  tx_tip: ['Textures: {cur}{of} · {s}\n{n} texture(s): {list}\nClick: the next size.',
    'Текстуры: {cur}{of} · {s}\nТекстур: {n} — {list}\nКлик: следующий размер.'],
  tx_of: [' of {max}', ' из {max}'], tx_none: ['No textures', 'Текстур нет'],
  ch_alb: ['Albedo (base color)', 'Albedo (базовый цвет)'], ch_met: ['Metallic', 'Metallic (металл)'],
  ch_rgh: ['Roughness', 'Roughness (шероховатость)'], ch_nrm: ['Normal map', 'Normal (карта нормалей)'],
  ch_emi: ['Emissive', 'Emissive (свечение)'], ch_ao: ['Ambient occlusion', 'AO (затенение)'],
  ch_tip: ['{c}\nWeight in the shader: {w}\nClick: off → 0.1 → 0.25 → 0.5 → 0.75 → 1.5 → 1', '{c}\nВес в шейдере: {w}\nКлик: выкл → 0.1 → 0.25 → 0.5 → 0.75 → 1.5 → 1'],
  ch_na: ['{c}\nThis model has no such channel.', '{c}\nУ модели нет этого канала.'],
  ch_flat: ['This texture is one flat value over the whole image, so the switch changes little.', 'Эта текстура однотонная — одно значение по всей площади, поэтому переключение почти не заметно.'],
  tx_blank: ['flat', 'однотонная'],
  ch_bake: ['{c}\nThe model has no AO channel.\nClick: bake it here, in the browser.', '{c}\nУ модели нет канала AO.\nКлик: запечь прямо здесь, в браузере.'],
  ao_baking: ['Baking AO… {n}%', 'Запекаю AO… {n}%'], ao_done: ['AO baked', 'AO запечён'],
  lt_key: ['Key light', 'Основной свет'], lt_fill: ['Ambient light', 'Заполняющий свет'], lt_rim: ['Rim light', 'Контровой свет'],
  lt_shadow: ['Shadow', 'Тень'], lt_exp: ['Exposure', 'Экспозиция'], lt_rot: ['Light direction', 'Направление света'],
  lt_tip: ['{c}\nStrength: {w}\nClick: off → 0.1 → 0.25 → 0.5 → 0.75 → 1.5 → 1', '{c}\nСила: {w}\nКлик: выкл → 0.1 → 0.25 → 0.5 → 0.75 → 1.5 → 1'],
  lt_rot_tip: ['{c}\nNow: {w}\nClick: turn by 45°', '{c}\nСейчас: {w}\nКлик: повернуть на 45°'],
  look_tip: ['Look: {l}\n{d}\nA second click resets the light.', 'Образ: {l}\n{d}\nПовторный клик сбрасывает свет.'],
  ld_studio: ['Soft studio light, full PBR.', 'Мягкий студийный свет, полный PBR.'], ld_toon: ['Two-tone cartoon shading with an outline of light.', 'Мультяшная заливка в два тона со световой каймой.'],
  ld_game: ['The texture colour with a light, soft shadow edge.', 'Цвет текстуры с лёгким светом и мягкой границей тени.'], ld_flat: ['The texture colour only, no light.', 'Только цвет текстуры, без света.'],
  ld_night: ['Dark scene, cold rim light.', 'Тёмная сцена, холодный контровой свет.'],
  tip_new: ['New model\nUpload a 3D model (GLB, FBX, OBJ, ZIP) or a picture.\nYou can also drop a file onto the page.', 'Новая модель\nЗагрузите 3D-модель (GLB, FBX, OBJ, ZIP) или картинку.\nФайл можно просто перетащить на страницу.'],
  tip_share: ['Copy the link\nThe model opens for everyone with your view settings.', 'Скопировать ссылку\nМодель откроется у всех с вашими настройками вида.'],
  tip_dl: ['Download\nFBX for Unity and Unreal, BLEND, GLB.\n⌨ D', 'Скачать\nFBX для Unity и Unreal, BLEND, GLB.\n⌨ D'],
  tip_user: ['Account\nYour models, plan and API keys.', 'Аккаунт\nВаши модели, тариф и API-ключи.'], tip_signin: ['Sign in\nWith Google: to download and keep your models.', 'Войти\nЧерез Google: чтобы скачивать и хранить модели.'],
  tip_home: ['AutoRig.online\nTo the home page.', 'AutoRig.online\nНа главную.'],
  tip_weights: ['Skin weights\nEvery bone in its colour: where it pulls the surface.\nA second click returns the material.\n⌨ 3 1', 'Веса скиннинга\nКаждая кость своим цветом: где она тянет поверхность.\nПовторный клик возвращает материал.\n⌨ 3 1'],
  tip_bones: ['Bones\nShow the skeleton over the model.\n⌨ B', 'Кости\nПоказать скелет поверх модели.\n⌨ B'],
  tip_reset: ['Reset the view\nThe camera returns to the front of the model.\n⌨ R', 'Сбросить вид\nКамера возвращается к модели спереди.\n⌨ R'],
  tip_pause: ['Pause / play\n⌨ Space', 'Пауза / воспроизведение\n⌨ Space'],
  tip_wire: ['Wireframe\nThe edges of the mesh over the model: the topology at a glance.\n⌨ W', 'Сетка (Wire)\nРёбра сетки поверх модели: топология видна сразу.\n⌨ W'],
  tip_tpose: ['T-pose\nThe model stands in its rest pose, the animation stops.\nA second click or any clip brings the motion back.\n⌨ T',
    'Т-поза\nМодель встаёт в исходную позу, анимация останавливается.\nПовторный клик или любой клип возвращает движение.\n⌨ T'], tip_clip: ['Animation: {n}\n{d} s', 'Анимация: {n}\n{d} с'],
  tip_lib: ['Animation library\nHundreds of clips: each plays on your model at once.', 'Библиотека анимаций\nСотни клипов: каждый сразу проигрывается на вашей модели.'],
  tip_close: ['Close\n⌨ Esc', 'Закрыть\n⌨ Esc'], tip_cat: ['Category: {c}\nIt decides the skeleton and the animation set.', 'Категория: {c}\nОт неё зависят скелет и набор анимаций.'],
  tip_private: ['Make private\nOnly you will see the model.', 'Сделать приватной\nМодель будете видеть только вы.'], tip_public: ['Private\nClick: make it public again.', 'Приватная\nКлик: снова сделать публичной.'],
  tip_delete: ['Delete the model\nFiles, pages and previews are erased.', 'Удалить модель\nФайлы, страницы и превью будут стёрты.'],
  topo_quad: ['Quads', 'Квады'], topo_tri: ['Triangles', 'Треугольники'], topo_irregular: ['Irregular', 'Нерегулярная'], topo_none: ['—', '—'],
  topo_d_quad: ['Quad topology: the triangles pair up into four-sided faces.', 'Квадовая топология: треугольники складываются в четырёхугольники.'],
  topo_d_tri: ['Triangulated: an even triangle mesh.', 'Триангулированная: ровная сетка из треугольников.'],
  topo_d_irregular: ['Irregular: uneven triangles, typical for scans and generated or decimated models.', 'Нерегулярная: неровные треугольники, как у сканов, сгенерированных или упрощённых моделей.'],
  topo_tip: ['Topology: {k}\n{d}\nTriangles: {t}\nVertices: {v}\nBones: {b}', 'Топология: {k}\n{d}\nТреугольников: {t}\nВершин: {v}\nКостей: {b}'],
  u_tris: ['tris', 'треуг.'], u_verts: ['verts', 'верш.'],
  rt_btn: ['Retopology', 'Ретопология'], rt_btn_tip: ['Retopology\nBuild lighter quad versions of the model (LODs) on the farm: the textures are baked over, the rig and the animations stay.', 'Ретопология\nСделать на ферме облегчённые квадовые версии модели (LOD): текстуры переносятся, риг и анимации остаются.'],
  rt_title: ['Retopology', 'Ретопология'], rt_sub: ['quads · Blender on the farm', 'квады · Blender на ферме'],
  rt_src: ['Now: {t} triangles · {v} vertices · {k}', 'Сейчас: {t} треугольников · {v} вершин · {k}'],
  rt_u_tris: ['Triangles', 'Треугольники'], rt_u_verts: ['Vertices', 'Вершины'],
  rt_quick: ['Add a LOD', 'Добавить LOD'], rt_custom: ['＋ custom', '＋ свой'], rt_custom_tip: ['Custom size\nAdds a LOD: type its exact size.', 'Свой размер\nДобавляет LOD: впишите точный размер.'],
  rt_pct_tip: ['{p}% of the original\n{n} {u}. Click adds or removes this LOD.', '{p}% от оригинала\n{n} {u}. Клик добавляет или убирает этот LOD.'],
  rt_less: ['Smaller\n−20%', 'Меньше\n−20%'], rt_more: ['Larger\n+25%', 'Больше\n+25%'], rt_del: ['Remove this LOD', 'Убрать этот LOD'],
  rt_max: ['Three LODs at most', 'Не больше трёх LOD'],
  rt_tex: ['Carry the textures over (bake)', 'Перенести текстуры (запечь)'], rt_tex_size: ['Texture size', 'Размер текстур'], rt_tex_orig: ['as the original', 'как в оригинале'],
  rt_tex_tip: ['Bake the textures\nThe colour, roughness and a normal map of the original are baked onto the new mesh, so the LOD keeps its look.', 'Запечь текстуры\nЦвет, шероховатость и карта нормалей оригинала переносятся на новую сетку, поэтому LOD выглядит как оригинал.'],
  rt_keep: ['The skeleton, the skin weights and every animation are kept.', 'Скелет, веса скиннинга и все анимации сохраняются.'],
  rt_go: ['Start', 'Запустить'], rt_go_n: ['Start · {n} LODs', 'Запустить · LOD: {n}'],
  rt_queued: ['in the farm queue', 'в очереди фермы'], rt_running: ['retopology', 'ретопология'], rt_failed: ['failed', 'не удалось'],
  rt_show: ['Show', 'Показать'], rt_show_tip: ['Show this LOD in the viewer', 'Показать этот LOD во вьювере'], rt_dl_tip: ['Download this LOD', 'Скачать этот LOD'],
  rt_again: ['New retopology', 'Новая ретопология'],
  rt_method: ['Method', 'Способ'],
  rt_m_quads: ['Quads', 'Квады'],
  rt_m_shape: ['Keep shape', 'Форма'],
  rt_m_qr: ['Quad Remesher', 'Quad Remesher'],
  rt_m_quads_tip: ['Quads (Blender)\nAn even all-quad mesh. Thin parts - spikes, horns, fingers - can come out lumpy.', 'Квады (Blender)\nРовная сетка целиком из квадов. Тонкие детали — шипы, рога, пальцы — могут выйти комками.'],
  rt_m_shape_tip: ['Keep shape\nThe silhouette and the thin parts stay, the size is hit exactly. The mesh is uneven: triangles with some quads.', 'Сохранить форму\nСилуэт и тонкие детали остаются, размер попадает точно. Сетка неровная: треугольники с частью квадов.'],
  rt_m_qr_tip: ['Quad Remesher\nThe best quad flow, a paid add-on. It is not installed on the farm yet.', 'Quad Remesher\nЛучшая квадовая топология, платный аддон. На ферме пока не установлен.'],
  rt_by_quadriflow: ['Blender quads', 'квады Blender'],
  rt_by_decimate: ['shape kept', 'сохранена форма'],
  rt_owner: ['Only the owner of this task can start a retopology. Upload your own model to try it.', 'Запустить ретопологию может только владелец задачи. Загрузите свою модель, чтобы попробовать.'],
  rt_sent: ['Sent to the farm', 'Отправлено на ферму'], rt_busy: ['Wait for the running retopology to finish', 'Дождитесь окончания текущей ретопологии'],
  rt_result: ['{t} tris · {v} verts · {q}% quads', '{t} треуг. · {v} верш. · квадов {q}%'], rt_shown: ['On screen', 'На экране'],
  rt_orig: ['Original', 'Оригинал'], rt_orig_tip: ['Original\nThe model as it was uploaded and rigged.', 'Оригинал\nМодель в том виде, как она загружена и зариггена.'],
  rt_lod_tip: ['LOD\n{t} triangles · {v} vertices. Click shows it in the viewer.', 'LOD\n{t} треугольников · {v} вершин. Клик показывает его во вьювере.'],
  b_tg: ['Link for Telegram\nCopies a link that opens this model as an app inside Telegram.', 'Ссылка для Telegram\nКопирует ссылку, которая открывает модель как приложение в Telegram.'],
  tg_copied: ['Telegram link copied', 'Ссылка для Telegram скопирована'],
  b_agent: ['AI Agent Skill & MCP Server\nCopies the instructions for your AI agent: the guide, the MCP server and the upload command.', 'AI Agent Skill & MCP Server\nКопирует инструкцию для вашего ИИ-агента: гайд, MCP-сервер и команду загрузки.'],
  agent_copied: ['Instructions for your AI agent copied — paste them into the agent', 'Инструкция для ИИ-агента скопирована — вставьте её агенту'],
  w_off: ['off', 'выкл'],
  reset_all: ['reset', 'сброс'],
};
const tr = (k, vars) => {
  let s = LANG === 'en' ? (T[k] || [k])[0] : RU ? (T[k] || [k, k])[1] : ((T4[LANG] || {})[k] || (T[k] || [k])[0]);
  if (vars) for (const [a, b] of Object.entries(vars)) s = s.replace(`{${a}}`, b);
  return s;
};
document.querySelectorAll('[data-t]').forEach((el) => { el.textContent = tr(el.dataset.t); });
document.querySelectorAll('[data-t-title]').forEach((el) => { const t = tr(el.dataset.tTitle); el.setAttribute('aria-label', t.split('\n')[0]); el.title = t; });

for (const [id, key] of [['t4-new', 'tip_new'], ['t4-share', 'tip_share'], ['t4-dl', 'tip_dl'], ['t4-bones', 'tip_bones'], ['t4-drawer-close', 'tip_close']]) {
  const n = document.getElementById(id);
  if (n) n.title = tr(key);
}
{
  const w = document.querySelector('#t4-modes [data-mode="weights"]'), logo = document.querySelector('.t4-logo');
  if (w) w.title = tr('tip_weights');
  if (logo) logo.title = tr('tip_home');
}
const funnel = (ev, data) => { try { window.autorigFunnel && window.autorigFunnel.track(ev, { task_id: taskId, ...data }); } catch (e) { /* ignore */ } };
async function api(path, init) {
  const opt = { credentials: 'same-origin', cache: 'no-store', headers: { Accept: 'application/json' }, ...(init || {}) };
  if (opt.body && typeof opt.body === 'string') opt.headers['Content-Type'] = 'application/json';
  try {
    const r = await fetch(path, opt);
    let body = null;
    try { body = await r.json(); } catch (e) { /* not json */ }
    return { ok: r.ok, status: r.status, body };
  } catch (e) { return { ok: false, status: 0, body: null }; }
}
let toastTimer = 0;
function toast(text, ms = 2600) {
  const el = $('t4-toast');
  el.textContent = text; el.hidden = !text;
  clearTimeout(toastTimer);
  if (text && ms) toastTimer = setTimeout(() => { el.hidden = true; }, ms);
}
const fmtN = (n) => (n >= 1e6 ? `${(n / 1e6).toFixed(2)}M` : n >= 1e4 ? `${Math.round(n / 1e3)}k` : n >= 1e3 ? `${(n / 1e3).toFixed(1)}k` : String(n));
const RTL = document.documentElement.dir === 'rtl';
// a number with its thousands separator; in right-to-left text it is isolated, so its groups keep their order
const fmtFull = (n) => { const t = String(Math.round(n)).replace(/\B(?=(\d{3})+(?!\d))/g, ' '); return RTL ? `⁦${t}⁩` : t; };
// The model's numbers, top left (owner 2026-11-29: «иконку с количеством треугольников в модели, тип её топологии …
// и показывалось количество вершин»): the icon is the topology, found by the viewer once the model is in.
const TOPO_ICON = {
  quad: '<rect x="4" y="4" width="16" height="16" rx="1.5"/><path d="M12 4v16M4 12h16"/>',
  tri: '<path d="M12 3.5L21 20H3z"/><path d="M7.5 11.8h9M12 20l-4.5-8.2M12 20l4.5-8.2"/>',
  irregular: '<path d="M4 6l7-2.5 9 4-3 9-8.5 3.5L3 14z"/><path d="M11 3.5l1.5 8L4 6M12.5 11.5L20 7.5M12.5 11.5L17 16.5M12.5 11.5l-4 8.5M12.5 11.5L3 14"/>',
  none: '<path d="M12 3.5L21 20H3z"/>',
};
function showTopo(info, topo) {
  const box = $('t4-topo');
  if (!box) return;
  const kind = topo && TOPO_ICON[topo.kind] ? topo.kind : 'none';
  box.hidden = false;
  box.dataset.kind = kind;
  box.innerHTML = `<svg viewBox="0 0 24 24" aria-hidden="true">${TOPO_ICON[kind]}</svg><b></b><i></i><em></em><b></b><i></i>`;
  const k = box.children;
  k[1].textContent = fmtN(info.tris); k[2].textContent = tr('u_tris');
  k[3].textContent = kind === 'none' ? '' : tr(`topo_${kind}`);
  k[4].textContent = fmtN(info.verts); k[5].textContent = tr('u_verts');
  box.title = tr('topo_tip', { k: kind === 'none' ? '…' : tr(`topo_${kind}`), d: kind === 'none' ? '' : tr(`topo_d_${kind}`),
    t: fmtFull(info.tris), v: fmtFull(info.verts), b: String(info.bones) });
  box.setAttribute('aria-label', `${fmtFull(info.tris)} ${tr('u_tris')}, ${fmtFull(info.verts)} ${tr('u_verts')}`);
}


// ------------------------------------------------------------------ tooltips (owner 2026-11-29)
// «кастомные тултипы красивые сделай, а нативные убери … проработай тултипы для всего интерфейса в едином стиле».
// Every `title` on the page is moved to data-tip (the browser's own tooltip never shows) and drawn by one element.
// A tip is lines: the first is the name, the rest explain; a line that starts with "⌨ " lists keys.
const tipEl = document.createElement('div');
tipEl.className = 't4-tip'; tipEl.setAttribute('role', 'tooltip'); tipEl.hidden = true;
document.body.appendChild(tipEl);
let tipFor = null, tipTimer = 0, tipTouch = 0;
function adoptTitle(n) {
  if (!n || n.nodeType !== 1 || !n.hasAttribute('title')) return;
  const t = n.getAttribute('title');
  n.removeAttribute('title');
  if (!t) { n.removeAttribute('data-tip'); return; }
  n.setAttribute('data-tip', t);
  if (!n.hasAttribute('aria-label') && !n.textContent.trim()) n.setAttribute('aria-label', t.split('\n')[0]);
  if (tipFor === n && !tipEl.hidden) showTip(n);
}
function showTip(n) {
  const text = n.getAttribute('data-tip');
  if (!text) return;
  tipFor = n;
  tipEl.textContent = '';
  text.split('\n').forEach((line, i) => {
    if (!line.trim()) return;
    if (line.startsWith('⌨ ')) {
      const row = el('div', { class: 't4-tip-keys' });
      for (const k of line.slice(2).split(/\s+/).filter(Boolean)) row.append(el('kbd', {}, k));
      tipEl.append(row);
    } else tipEl.append(el(i === 0 ? 'b' : 'span', {}, line));
  });
  tipEl.hidden = false;
  tipEl.classList.remove('on');
  const r = n.getBoundingClientRect(), w = tipEl.offsetWidth, h = tipEl.offsetHeight, vw = document.documentElement.clientWidth;
  const above = r.top - h - 10 >= 4 && r.top > innerHeight * 0.35;
  const x = Math.max(6, Math.min(vw - w - 6, r.left + r.width / 2 - w / 2));
  tipEl.style.left = `${x}px`;
  tipEl.style.top = `${above ? r.top - h - 9 : r.bottom + 9}px`;
  tipEl.dataset.side = above ? 'top' : 'bottom';
  tipEl.style.setProperty('--ax', `${Math.max(12, Math.min(w - 12, r.left + r.width / 2 - x))}px`);
  void tipEl.offsetWidth;
  tipEl.classList.add('on');
}
function hideTip() { clearTimeout(tipTimer); tipFor = null; tipEl.classList.remove('on'); tipEl.hidden = true; }
document.querySelectorAll('[title]').forEach(adoptTitle);
new MutationObserver((list) => {
  for (const m of list) {
    if (m.type === 'attributes') adoptTitle(m.target);
    else for (const n of m.addedNodes) if (n.nodeType === 1) { adoptTitle(n); n.querySelectorAll && n.querySelectorAll('[title]').forEach(adoptTitle); }
  }
}).observe(document.body, { subtree: true, childList: true, attributes: true, attributeFilter: ['title'] });
document.addEventListener('pointerover', (e) => {
  if (e.pointerType === 'touch') return;
  const n = e.target.closest && e.target.closest('[data-tip]');
  if (!n || n === tipFor) return;
  clearTimeout(tipTimer);
  tipTimer = setTimeout(() => showTip(n), tipEl.hidden ? 320 : 60);
  tipFor = n;
});
document.addEventListener('pointerout', (e) => {
  const n = e.target.closest && e.target.closest('[data-tip]');
  if (n && (!e.relatedTarget || !n.contains(e.relatedTarget))) hideTip();
});
document.addEventListener('pointerdown', (e) => {          // a click hides the tip; a held finger shows it instead of clicking
  hideTip();
  if (e.pointerType !== 'touch') return;
  const n = e.target.closest && e.target.closest('[data-tip]');
  clearTimeout(tipTouch);
  if (n) tipTouch = setTimeout(() => { showTip(n); n.dataset.tipHeld = '1'; }, 480);
}, true);
for (const ev of ['pointerup', 'pointercancel']) document.addEventListener(ev, () => { clearTimeout(tipTouch); if (!tipEl.hidden && tipFor && tipFor.dataset.tipHeld) setTimeout(hideTip, 1800); }, true);
document.addEventListener('click', (e) => {
  const n = e.target.closest && e.target.closest('[data-tip-held]');
  if (n) { delete n.dataset.tipHeld; e.stopPropagation(); e.preventDefault(); }
}, true);
addEventListener('scroll', hideTip, true); addEventListener('blur', hideTip); addEventListener('resize', hideTip);
document.addEventListener('focusin', (e) => { const n = e.target.closest && e.target.closest('[data-tip]'); if (n && n.matches(':focus-visible')) showTip(n); });
document.addEventListener('focusout', hideTip);

// ------------------------------------------------------------------ viewer
const viewer = createViewer($('t4-view'));
window.__t4viewer = viewer;                              // for support and lab checks from the console
let loadingKey = '', modelKey = '', modelBusy = false, lastState = null, manifest = null;

viewer.on('model', (info) => {
  showTopo(info, null);
  rtModel(info, null);
  ptModel(info);
  setTimeout(() => { try { const tp = viewer.topology(); showTopo(info, tp); rtModel(info, tp); } catch (e) { console.warn('topology', e); } }, 700);
  const box = $('t4-clips');
  box.innerHTML = '';
  if (info.rigged && info.clips.length) {
    const pp = document.createElement('button');
    pp.className = 't4-chipbtn t4-pp'; pp.id = 't4-pp'; pp.textContent = '❚❚'; pp.title = tr('tip_pause');
    pp.onclick = () => viewer.togglePause();
    box.appendChild(pp);
    const tp = document.createElement('button');
    tp.className = 't4-chipbtn t4-pp t4-tpose'; tp.id = 't4-tpose'; tp.type = 'button'; tp.title = tr('tip_tpose');
    tp.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="4.6" r="2.1"/><path d="M3.5 9.2h17M12 6.8v7M12 13.8l-3.4 6.7M12 13.8l3.4 6.7"/></svg>';
    tp.classList.toggle('on', viewer.rest);
    tp.onclick = () => { viewer.skip(); viewer.setRest(!viewer.rest); saveSoon(); };
    box.appendChild(tp);
    for (const c of info.clips) {
      const b = document.createElement('button');
      b.className = 't4-chipbtn'; b.dataset.clip = c.name; b.textContent = c.name.replace(/_/g, ' ');
      b.title = tr('tip_clip', { n: b.textContent, d: Number(c.duration || 0).toFixed(1) });
      b.onclick = () => { viewer.skip(); viewer.playClip(c.name); saveSoon(); };
      box.appendChild(b);
    }
    if (libRun()) {                                       // the animation library (2026-11-19)
      const lb = document.createElement('button');
      lb.className = 't4-chipbtn t4-libbtn'; lb.id = 't4-lib'; lb.textContent = `＋ ${tr('lib_btn')}`; lb.title = tr('tip_lib');
      lb.onclick = () => { viewer.skip(); openDrawer('lib'); };
      box.appendChild(lb);
    }
  }
  $('t4-dock').hidden = false;
  $('t4-modes').classList.toggle('norig', !info.rigged || !info.bones);
  syncShader();
  if (view.wantAo && !viewer.tex.aoMap) bakeAo(true);
});
viewer.on('clip', ({ name, paused }) => {
  document.querySelectorAll('#t4-clips [data-clip]').forEach((b) => b.classList.toggle('on', b.dataset.clip === name));
  const tp = $('t4-tpose');
  if (tp) tp.classList.toggle('on', viewer.rest);
  const pp = $('t4-pp');
  if (pp) pp.textContent = paused ? '▶' : '❚❚';
});
$('t4-view').addEventListener('pointerdown', () => viewer.skip());

let mode = 'pbr';
function setMode(next) {
  mode = next === 'weights' ? 'weights' : 'pbr';
  viewer.setMode(mode);
  document.querySelectorAll('#t4-modes [data-mode]').forEach((b) => b.classList.toggle('on', b.dataset.mode === mode));
}
document.querySelectorAll('#t4-modes [data-mode]').forEach((b) => {
  b.onclick = () => {
    if (b.dataset.mode === 'pbr' && mode === 'pbr') { resetChannels(b); return; }   // a second click on the shader: reset
    setMode(b.dataset.mode === mode ? 'pbr' : b.dataset.mode); saveSoon();          // Weights is a toggle
  };
});
// Looks (owner 2026-11-16): one click = a shader + a light; kept per browser, ?look=<name> opens the page in one
function setLook(name, keep) {
  if (!viewer.setLook(name)) return;
  document.querySelectorAll('#t4-looks [data-look]').forEach((b) => b.classList.toggle('on', b.dataset.look === name));
  if (keep) try { localStorage.setItem('t4_look', name); } catch (e) { /* private mode */ }
}
document.querySelectorAll('#t4-looks [data-look]').forEach((b) => {
  b.onclick = () => {
    if (viewer.look === b.dataset.look && lightsChanged()) resetLights(b);          // a second click on the look: reset the light
    else setLook(b.dataset.look, true);
    saveSoon();
  };
  b.title = tr('look_tip', { l: b.textContent, d: tr(`ld_${b.dataset.look}`) });
});
{
  let look0 = new URLSearchParams(location.search).get('look') || '';
  if (!look0) try { look0 = localStorage.getItem('t4_look') || ''; } catch (e) { /* private mode */ }
  setLook(viewer.looks.includes(look0) ? look0 : 'studio', false);
}
let bonesOn = false;
$('t4-bones').onclick = () => { bonesOn = !bonesOn; viewer.setBones(bonesOn); $('t4-bones').classList.toggle('on', bonesOn); saveSoon(); };
if ($('t4-replay')) $('t4-replay').onclick = () => viewer.replay();   // the button is gone (owner 2026-11-29); an old cached page may still have it
$('t4-reset').onclick = () => viewer.resetView();


// ------------------------------------------------------------------ shader channels, texture size, light (owner 2026-11-29)
// «слева от Текстуры - иконка размера текстур … Текстуры поменять на тип шейдера … вместо глины кнопки отвечающие за
// включение или отключение из шейдера соответствующего канала … иконками … клик сначала отключает его, следующий клик
// делает вес 0.1 0.25 0.5 0.75 1.5 1 … цифры должны при переключении просто всплывать и исчезать … Так же надо сделать
// для панели освещения … чтобы параметры вьювера сохранялись на сервере для каждой задачи».
const CYCLE = [1, 0, 0.1, 0.25, 0.5, 0.75, 1.5];
const ROTS = [0, 45, 90, 135, 180, 225, 270, 315];
const ICON = {
  alb: '<path d="M12 3a9 9 0 1 0 0 18c1 0 1.6-.8 1.6-1.6 0-.5-.2-.8-.4-1.1-.3-.3-.4-.7-.4-1.1 0-.9.7-1.6 1.6-1.6h1.9A4.7 4.7 0 0 0 21 11.9C21 7 17 3 12 3z"/><circle cx="7.5" cy="11" r="1.1"/><circle cx="10.6" cy="7.3" r="1.1"/><circle cx="15.2" cy="7.5" r="1.1"/>',
  met: '<path d="M3 18.5h18l-3.4-7.5H6.4z"/><path d="M6.4 11l2.3-4.5h6.6l2.3 4.5"/><path d="M8.5 16.5l2.6-4"/>',
  rgh: '<path d="M2.5 17l2.4-3.2 2.4 3.2 2.4-3.2 2.4 3.2 2.4-3.2 2.4 3.2 2.4-3.2 2.4 3.2"/><path d="M7.6 10.4L5.8 5M12 9.8V3.6M16.4 10.4L18.2 5"/>',
  nrm: '<path d="M3 19q9-7 18 0"/><path d="M12 15.4V5.5M9 8.5l3-3 3 3"/>',
  emi: '<circle cx="12" cy="12" r="3.6"/><path d="M12 2.8v2.6M12 18.6v2.6M2.8 12h2.6M18.6 12h2.6M5.5 5.5l1.8 1.8M16.7 16.7l1.8 1.8M18.5 5.5l-1.8 1.8M7.3 16.7l-1.8 1.8"/>',
  ao: '<circle cx="12" cy="11" r="7.2"/><path d="M12 3.8a7.2 7.2 0 0 0 0 14.4z" fill="currentColor" stroke="none" opacity=".55"/><path d="M5 21h14"/>',
  key: '<circle cx="12" cy="12" r="4"/><path d="M12 2.5v3M12 18.5v3M2.5 12h3M18.5 12h3M5.3 5.3l2.1 2.1M16.6 16.6l2.1 2.1M18.7 5.3l-2.1 2.1M7.4 16.6l-2.1 2.1"/>',
  fill: '<path d="M4 15a8 8 0 0 1 16 0z"/><path d="M2.5 19h19"/><path d="M12 3.5v1.6M5.2 6.4l1.1 1.1M18.8 6.4l-1.1 1.1"/>',
  rim: '<circle cx="12" cy="12" r="6.5" opacity=".45"/><path d="M12 3.2a8.8 8.8 0 0 1 8.8 8.8" stroke-width="2.6"/>',
  shadow: '<circle cx="11" cy="9" r="5.4"/><ellipse cx="14" cy="19" rx="7" ry="1.9" fill="currentColor" stroke="none" opacity=".6"/>',
  exp: '<rect x="3.5" y="3.5" width="17" height="17" rx="3"/><path d="M6.5 17.5l11-11"/><path d="M6.6 8.2h3.6M8.4 6.4V10M14 16.2h3.6"/>',
  rot: '<path d="M19 12a7 7 0 1 1-2.1-5"/><path d="M19.5 3.5v4.2h-4.2"/><circle cx="12" cy="12" r="1.7" fill="currentColor" stroke="none"/>',
};
const CHS = ['alb', 'met', 'rgh', 'nrm', 'emi', 'ao'];
const LTS = ['key', 'fill', 'rim', 'shadow', 'exp', 'rot'];
const view = { canSave: false, timer: 0, tex: 0, wantAo: false, baking: false };
const wText = (w) => (w === 0 ? tr('w_off') : `×${String(w)}`);
const sizeLabel = (px) => (px >= 1024 ? `${Math.round(px / 1024)}K` : String(px));
function pop(btn, text) {                                 // the value floats up from the button and fades
  const host = $('t4-stage'), r = btn.getBoundingClientRect(), h = host.getBoundingClientRect();
  const n = el('span', { class: 't4-pop' }, text);
  n.style.left = `${r.left - h.left + r.width / 2}px`;
  n.style.top = `${r.top - h.top}px`;
  host.appendChild(n);
  setTimeout(() => n.remove(), 1100);
}
function chButton(id, kind) {
  const b = el('button', { class: 't4-chipbtn t4-ch', type: 'button' });
  b.dataset[kind] = id;
  b.innerHTML = `<svg viewBox="0 0 24 24" aria-hidden="true">${ICON[id]}</svg><b></b>`;
  return b;
}
function paintWeight(b, w, tip) {
  b.classList.toggle('off', w === 0);
  b.classList.toggle('mod', w !== 0 && w !== 1);
  b.lastElementChild.textContent = w !== 0 && w !== 1 ? String(w) : '';
  b.title = tip; b.setAttribute('aria-label', tip.split('\n').slice(0, 2).join(': '));
}
function chState(id) {                                    // on | na (no such channel) | bake (AO: can be baked here)
  const t = viewer.tex, c = t.channels || {};
  if (t.shader === 'unlit' || t.shader === 'none') return 'na';
  if (id === 'ao') return t.aoMap || t.aoBaked ? 'on' : 'bake';
  return c[id] ? 'on' : 'na';                             // the texture is in the file: the channel is a switch
}
function syncChannels() {
  const ws = viewer.channels;
  document.querySelectorAll('#t4-chs [data-ch]').forEach((b) => {
    const id = b.dataset.ch, state = chState(id), name = tr(`ch_${id}`);
    b.hidden = id === 'emi' && state === 'na';
    b.classList.toggle('na', state === 'na');
    b.classList.toggle('bake', state === 'bake');
    b.disabled = state === 'na';
    if (state === 'na') { paintWeight(b, 1, tr('ch_na', { c: name })); return; }
    if (state === 'bake') { paintWeight(b, 1, tr('ch_bake', { c: name })); return; }
    const flat = (viewer.tex.channels[id] || {}).blank ? `\n${tr('ch_flat')}` : '';
    paintWeight(b, ws[id], tr('ch_tip', { c: name, w: wText(ws[id]) }) + flat);
  });
}
function syncLights() {
  const ls = viewer.lights;
  document.querySelectorAll('#t4-lts [data-lt]').forEach((b) => {
    const id = b.dataset.lt, name = tr(`lt_${id}`);
    if (id === 'rot') {
      b.classList.toggle('mod', ls.rot !== 0);
      b.lastElementChild.textContent = ls.rot ? `${ls.rot}°` : '';
      b.title = tr('lt_rot_tip', { c: name, w: `${ls.rot}°` }); b.setAttribute('aria-label', `${name}: ${ls.rot}°`);
    } else paintWeight(b, ls[id], tr('lt_tip', { c: name, w: wText(ls[id]) }));
  });
}
function syncShader() {
  const t = viewer.tex, name = tr(`sh_${t.shader}`);
  const sb = $('t4-shader');
  if (sb) { sb.textContent = name; sb.title = tr('sh_tip', { s: name }); sb.setAttribute('aria-label', name); }
  const tb = $('t4-texsize');
  if (tb) {
    tb.hidden = !t.sizes.length;
    if (t.sizes.length) {
      const cur = sizeLabel(t.size), max = sizeLabel(t.native);
      const names = { alb: 'Albedo', nrm: 'Normal', rgh: 'Roughness', met: 'Metallic', emi: 'Emissive', ao: 'AO' };
      const list = Object.keys(names).filter((k) => t.channels[k]).map((k) => `${names[k]} ${t.channels[k].w}×${t.channels[k].h}${t.channels[k].blank ? ` (${tr('tx_blank')})` : ''}`).join(', ');
      tb.firstElementChild.textContent = cur;
      tb.classList.toggle('mod', t.size !== t.native);
      tb.title = tr('tx_tip', { cur, of: t.size !== t.native ? tr('tx_of', { max }) : '', n: String(t.textures), list, s: name });
      tb.setAttribute('aria-label', `${cur}`);
    }
  }
  syncChannels();
}
async function bakeAo(silent) {
  if (view.baking || viewer.tex.aoBaked || viewer.tex.aoMap) return;
  view.baking = true;
  const b = document.querySelector('#t4-chs [data-ch="ao"]');
  if (b) b.classList.add('busy');
  try {
    const ok = await viewer.bakeAO((f) => { if (!silent) toast(tr('ao_baking', { n: String(Math.round(f * 100)) }), 0); });
    if (ok && !silent) toast(tr('ao_done'), 1400); else if (!silent) toast('', 0);
  } catch (e) { console.warn('ao bake', e); if (!silent) toast('', 0); }
  view.baking = false;
  if (b) b.classList.remove('busy');
  syncChannels();
}
function clickChannel(b) {
  const id = b.dataset.ch, state = chState(id);
  if (state === 'na') return;
  if (mode !== 'pbr') setMode('pbr');
  if (state === 'bake') {                                 // no AO in the file: the first click bakes it
    view.wantAo = true;
    viewer.setChannel('ao', 1);
    bakeAo(false).then(saveSoon);
    return;
  }
  const cur = viewer.channels[id], i = CYCLE.indexOf(cur);
  const next = CYCLE[(i + 1) % CYCLE.length];
  viewer.setChannel(id, next);
  pop(b, wText(next));
  syncChannels();
  saveSoon();
}
function clickLight(b) {
  const id = b.dataset.lt, cur = viewer.lights[id];
  const list = id === 'rot' ? ROTS : CYCLE, i = list.indexOf(cur);
  const next = list[(i + 1) % list.length];
  viewer.setLight(id, next);
  pop(b, id === 'rot' ? `${next}°` : wText(next));
  syncLights();
  saveSoon();
}
function clickTexSize(b) {
  const t = viewer.tex;
  if (!t.sizes.length) return;
  const next = t.sizes[(t.sizes.indexOf(t.size) + 1) % t.sizes.length];
  viewer.setTexSize(next);
  view.tex = next === t.native ? 0 : next;
  pop(b, sizeLabel(next));
  syncShader();
  saveSoon();
}
const lightsChanged = () => { const l = viewer.lights; return LTS.some((k) => l[k] !== (k === 'rot' ? 0 : 1)); };
function resetLights(b) {
  for (const k of LTS) viewer.setLight(k, k === 'rot' ? 0 : 1);
  pop(b, tr('reset_all'));
  syncLights();
}
function resetChannels(b) {
  const ws = viewer.channels, t = viewer.tex;
  if (!CHS.some((k) => ws[k] !== 1) && t.size === t.native) return;
  for (const k of CHS) viewer.setChannel(k, 1);
  if (t.sizes.length) viewer.setTexSize(t.native);
  view.tex = 0;
  pop(b, tr('reset_all'));
  syncShader();
  saveSoon();
}
function setWire(on) {
  viewer.setWire(on);
  const b = $('t4-wire');
  if (b) b.classList.toggle('lit', viewer.wire);
}
{
  const chs = $('t4-chs'), lts = $('t4-lts');
  if (chs) for (const id of CHS) { const b = chButton(id, 'ch'); b.onclick = () => clickChannel(b); chs.appendChild(b); }
  if (chs) {                                             // Wire: the mesh edges over the model (owner 2026-11-30)
    const b = el('button', { class: 't4-chipbtn t4-ch t4-wire', id: 't4-wire', type: 'button', title: tr('tip_wire') });
    b.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 3l8 4.5v9L12 21l-8-4.5v-9z"/><path d="M12 3v18M4 7.5l16 9M20 7.5l-16 9"/></svg><b></b>';
    b.onclick = () => { setWire(!viewer.wire); saveSoon(); };
    chs.appendChild(b);
  }
  if (lts) for (const id of LTS) { const b = chButton(id, 'lt'); b.onclick = () => clickLight(b); lts.appendChild(b); }
  const tb = $('t4-texsize');
  if (tb) tb.onclick = () => clickTexSize(tb);
  syncShader(); syncLights();
}

// ------------------------------------------------------------------ retopology (owner 2026-11-29 / 30)
// «меню ретопологии в левом верхнем углу … кнопку Retopology с иконкой. по нажатии выбор генерации лодов 50% 25% 10% - с
// точным количеством таргет вершин для лодов и возможностью выбрать эти размеры вручную, например … лод1 25к лод2 10к
// лод3 1к … все 3 лода не должно быть делать обязательно … по дефолту таргет 10к триуглов … задача должна уходить на
// ферму и через блендер на ферме квад ретопологироваться». The interface first (shown with ?retopo=1 until it is agreed):
// up to three LODs, each an exact number the person can type; quick percent chips; triangles or vertices.
const RT_ON = params.get('retopo') !== '0';             // open to task owners (owner 2026-11-30: «Да, открыть»); ?retopo=0 hides it
const RT_MAX = 3, RT_MIN = 200;
const rt = { open: false, unit: 'tris', prefer: 'quads', lods: [], tex: true, texSize: 0, src: null, runs: null, canStart: false, form: false, viewing: null, poll: 0 };
const rtFmt = (n) => fmtFull(Math.round(n));
const rtSrc = () => (rt.src ? (rt.unit === 'tris' ? rt.src.tris : rt.src.verts) : 0);
const rtOther = (n) => (rt.unit === 'tris' ? Math.round(n / 2) : Math.round(n * 2));      // a quad mesh: 2 triangles per vertex
const rtClamp = (n) => Math.max(RT_MIN, Math.min(Math.max(RT_MIN, Math.floor(rtSrc() * 0.95)), Math.round(n)));
function rtParse(text) {                                  // "25k", "25к", "1.5k", "10 000", "10,000"
  const t = String(text || '').trim().toLowerCase().replace(/[\s_’'⁦⁩]/g, '');
  const m = /^([0-9]+(?:[.,][0-9]+)?)(k|к|m|м)?$/.exec(t.replace(/,(?=\d{3}\b)/g, ''));
  if (!m) return NaN;
  return Math.round(parseFloat(m[1].replace(',', '.')) * (m[2] === 'k' || m[2] === 'к' ? 1e3 : m[2] ? 1e6 : 1));
}
function rtDefault() {
  const src = rtSrc();
  rt.lods = [{ v: src > 12000 ? 10000 : rtClamp(src * 0.5), pct: src > 12000 ? 0 : 50 }];
}
function rtSort() { rt.lods.sort((a, b) => b.v - a.v); }
function rtTogglePct(p) {
  const i = rt.lods.findIndex((l) => l.pct === p);
  if (i >= 0) { if (rt.lods.length > 1) rt.lods.splice(i, 1); }
  else if (rt.lods.length < RT_MAX) rt.lods.push({ v: rtClamp(rtSrc() * p / 100), pct: p });
  else { toast(tr('rt_max'), 2200); return; }
  rtSort(); rtRender();
}
function rtAddCustom() {
  if (rt.lods.length >= RT_MAX) { toast(tr('rt_max'), 2200); return; }
  const low = rt.lods.length ? Math.min(...rt.lods.map((l) => l.v)) : rtSrc();
  const lod = { v: rtClamp(low / 2), pct: 0 };
  rt.lods.push(lod); rtSort(); rtRender();
  const inp = document.querySelector(`#t4-rt [data-lod="${rt.lods.indexOf(lod)}"] input`);
  if (inp) { inp.focus(); inp.select(); }
}
function rtSetUnit(u) {
  if (u === rt.unit) return;
  rt.unit = u;
  for (const l of rt.lods) l.v = rtClamp(l.pct ? rtSrc() * l.pct / 100 : (u === 'verts' ? l.v / 2 : l.v * 2));
  rtRender();
}
function rtRow(l, i) {
  const src = rtSrc(), unitWord = tr(rt.unit === 'tris' ? 'u_tris' : 'u_verts'), otherWord = tr(rt.unit === 'tris' ? 'u_verts' : 'u_tris');
  const inp = el('input', { type: 'text', inputmode: 'numeric', autocomplete: 'off', spellcheck: 'false', value: rtFmt(l.v), 'aria-label': `LOD${i + 1}` });
  const meta = el('span', { class: 't4-rt-meta' });
  const paint = () => { meta.textContent = `${(100 * l.v / src).toFixed(l.v / src < 0.1 ? 1 : 0)}% · ≈ ${rtFmt(rtOther(l.v))} ${otherWord}`; };
  const commit = () => {
    const n = rtParse(inp.value);
    if (Number.isFinite(n) && n > 0) { const v = rtClamp(n); if (v !== l.v) { l.v = v; l.pct = 0; } }
    rtSort(); rtRender();
  };
  inp.oninput = () => { const n = rtParse(inp.value); inp.classList.toggle('bad', !(Number.isFinite(n) && n >= RT_MIN && n <= src)); if (Number.isFinite(n) && n > 0) { l.v = rtClamp(n); l.pct = 0; paint(); rtFoot(); } };
  inp.onchange = commit;
  inp.onkeydown = (e) => { if (e.key === 'Enter') { e.preventDefault(); inp.blur(); } e.stopPropagation(); };
  const step = (k) => () => { l.v = rtClamp(l.v * k); l.pct = 0; rtSort(); rtRender(); };
  paint();
  const row = el('div', { class: 't4-rt-row' },
    el('b', { class: 't4-rt-name' }, `LOD${i + 1}`),
    el('span', { class: 't4-rt-num' },
      el('button', { type: 'button', class: 't4-rt-step', title: tr('rt_less'), onclick: step(0.8) }, '−'), inp,
      el('button', { type: 'button', class: 't4-rt-step', title: tr('rt_more'), onclick: step(1.25) }, '+')),
    el('i', {}, unitWord), meta,
    el('button', { type: 'button', class: 't4-rt-del', title: tr('rt_del'), disabled: rt.lods.length < 2, onclick: () => { rt.lods.splice(i, 1); rtRender(); } }, '×'));
  row.dataset.lod = String(i);
  return row;
}
function rtFoot() {
  const go = $('t4-rt-go');
  if (go) go.textContent = tr(rt.lods.length > 1 ? 'rt_go_n' : 'rt_go', { n: String(rt.lods.length) });
}
function rtRender() {
  const box = $('t4-rt');
  if (!box || !rt.src) return;
  box.textContent = '';
  const head = el('header', {}, el('b', {}, tr('rt_title')), el('span', {}, tr('rt_sub')),
    el('button', { class: 't4-x', type: 'button', title: tr('tip_close'), onclick: rtClose }, '×'));
  if ((rt.runs || []).length && !(rt.form && !rtActive())) { box.append(head, rtJobs()); return; }
  const unit = el('div', { class: 't4-rt-seg', role: 'group' },
    el('button', { type: 'button', class: rt.unit === 'tris' ? 'on' : '', onclick: () => rtSetUnit('tris') }, tr('rt_u_tris')),
    el('button', { type: 'button', class: rt.unit === 'verts' ? 'on' : '', onclick: () => rtSetUnit('verts') }, tr('rt_u_verts')));
  const method = el('div', { class: 't4-rt-method' }, el('span', {}, tr('rt_method')), el('div', { class: 't4-rt-seg', role: 'group' },
    el('button', { type: 'button', class: rt.prefer === 'quads' ? 'on' : '', title: tr('rt_m_quads_tip'), onclick: () => { rt.prefer = 'quads'; rtRender(); } }, tr('rt_m_quads')),
    el('button', { type: 'button', class: rt.prefer === 'shape' ? 'on' : '', title: tr('rt_m_shape_tip'), onclick: () => { rt.prefer = 'shape'; rtRender(); } }, tr('rt_m_shape')),
    el('button', { type: 'button', class: 'na', title: tr('rt_m_qr_tip'), 'aria-disabled': 'true' }, tr('rt_m_qr'))));
  const quick = el('div', { class: 't4-rt-quick' }, el('span', {}, tr('rt_quick')));
  for (const p of [50, 25, 10]) {
    const on = rt.lods.some((l) => l.pct === p);
    quick.append(el('button', { type: 'button', class: `t4-rt-chip${on ? ' on' : ''}`, title: tr('rt_pct_tip', { p: String(p), n: rtFmt(rtSrc() * p / 100), u: tr(rt.unit === 'tris' ? 'u_tris' : 'u_verts') }), onclick: () => rtTogglePct(p) }, `${p}%`));
  }
  quick.append(el('button', { type: 'button', class: 't4-rt-chip add', title: tr('rt_custom_tip'), onclick: rtAddCustom }, tr('rt_custom')));
  const list = el('div', { class: 't4-rt-list' });
  rt.lods.forEach((l, i) => list.append(rtRow(l, i)));
  const texCb = el('input', { type: 'checkbox', checked: rt.tex });
  texCb.onchange = () => { rt.tex = texCb.checked; rtRender(); };
  const t = viewer.tex, sizes = (t.sizes && t.sizes.length ? t.sizes : [2048, 1024, 512]).filter((px) => px >= 512);
  const sel = el('select', { disabled: !rt.tex, 'aria-label': tr('rt_tex_size') });
  for (const px of sizes) sel.append(el('option', { value: String(px), selected: (rt.texSize || sizes[0]) === px }, `${sizeLabel(px)}${px === sizes[0] ? ` · ${tr('rt_tex_orig')}` : ''}`));
  sel.onchange = () => { rt.texSize = Number(sel.value); };
  const opts = el('div', { class: 't4-rt-opts' },
    el('label', { title: tr('rt_tex_tip') }, texCb, ` ${tr('rt_tex')}`), sel,
    el('p', {}, tr('rt_keep')));
  const foot = el('footer', {},
    el('button', { class: 't4-btn', type: 'button', onclick: rtClose }, tr('del_no')),
    el('button', { class: 't4-btn primary', type: 'button', id: 't4-rt-go', onclick: rtStart }, ''));
  box.append(head,
    el('p', { class: 't4-rt-src' }, tr('rt_src', { t: rtFmt(rt.src.tris), v: rtFmt(rt.src.verts), k: rt.src.kind ? tr(`topo_${rt.src.kind}`) : '…' })),
    unit, method, quick, list, opts, foot);
  rtFoot();
}
// After «Start» (POST /api/t4/retopo/<task>): one line per LOD with its state from the farm queue. A ready LOD can be
// shown in the viewer or downloaded; earlier retopologies of the task stay in the list.
const rtApi = () => `/api/t4/retopo/${encodeURIComponent(taskId)}`;
const rtActive = () => (rt.runs || []).some((r) => r.lods.some((l) => l.state === 'queued' || l.state === 'running'));
const rtReady = () => (rt.runs || []).flatMap((r) => r.lods.filter((l) => l.state === 'ready').map((l) => ({ ...l, unit: r.unit, run: r.id })));
function rtElapsed(l) {
  const t0 = Number(l.started_at) || 0;
  if (!t0) return '';
  const s = Math.max(0, Math.round(Date.now() / 1000 - t0));
  return ` · ${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`;
}
function rtJobs() {
  const wrap = el('div', { class: 't4-rt-jobs' });
  (rt.runs || []).forEach((run, ri) => {
    if (ri > 0) wrap.append(el('p', { class: 't4-rt-old' }, new Date(run.created_at * 1000).toLocaleString(LANG, { dateStyle: 'medium', timeStyle: 'short' })));
    run.lods.forEach((j, i) => {
      const unitWord = tr(run.unit === 'tris' ? 'u_tris' : 'u_verts');
      const state = j.state === 'ready' ? tr('dl_ready') : j.state === 'queued' ? tr('rt_queued') : j.state === 'failed' ? tr('rt_failed') : `${tr('rt_running')}${rtElapsed(j)}`;
      const shown = rt.viewing && rt.viewing.url === j.url;
      const row = el('div', { class: `t4-rt-job ${j.state}${shown ? ' shown' : ''}` },
        el('b', {}, `LOD${i + 1}`), el('span', {}, `${rtFmt(j.target)} ${unitWord}`), el('em', {}, state),
        el('i', {}, el('i', {})));
      if (j.state === 'ready') {
        const by = /quadriflow/.test(String(j.method || '')) ? tr('rt_by_quadriflow') : /decimate/.test(String(j.method || '')) ? tr('rt_by_decimate') : '';
        row.append(el('p', {}, tr('rt_result', { t: rtFmt(j.tris || 0), v: rtFmt(j.verts || 0), q: String(Math.round(100 * (j.quad_share || 0))) }) + (by ? ` · ${by}` : '')),
          el('span', { class: 't4-rt-acts' },
            el('button', { class: `t4-btn${shown ? ' primary' : ''}`, type: 'button', title: tr('rt_show_tip'), onclick: () => rtShow(j, run) }, tr(shown ? 'rt_shown' : 'rt_show')),
            el('button', { class: 't4-btn', type: 'button', title: tr('rt_dl_tip'), onclick: () => rtDownload(j) }, tr('b_download'))));
      } else if (j.state === 'failed') row.append(el('p', { class: 'err' }, String(j.error || tr('rt_failed'))));
      wrap.append(row);
    });
  });
  const foot = el('footer', {});
  if (rt.viewing) foot.append(el('button', { class: 't4-btn', type: 'button', onclick: rtShowOriginal }, tr('rt_orig')));
  foot.append(el('button', { class: 't4-btn', type: 'button', disabled: rtActive(), title: rtActive() ? tr('rt_busy') : '', onclick: () => { rt.form = true; rtRender(); } }, tr('rt_again')));
  wrap.append(foot);
  return wrap;
}
async function rtLoad() {
  if (!UUID.test(taskId)) return;
  const r = await api(rtApi());
  if (!r.ok || !r.body) return;
  rt.canStart = !!r.body.can_start;
  rt.runs = r.body.runs || [];
  rtSync();
}
function rtSync() {                                       // the button, the LOD switcher, the panel and the poll follow the state
  const b = $('t4-retopo');
  if (b && rt.src) b.hidden = !(rt.src.rigged && rt.src.tris > RT_MIN * 2);   // visible to everyone; starting is the owner's
  if (b) b.classList.toggle('busy', rtActive());
  rtSwitcher();
  if (rt.open) rtRender();
  clearTimeout(rt.poll);
  if (rtActive()) rt.poll = setTimeout(rtLoad, 4000);
}
async function rtStart() {
  if (!rt.canStart) { toast(tr('rt_owner'), 5200); return; }   // everyone sees the menu, the owner starts the work
  const go = $('t4-rt-go');
  if (go) go.disabled = true;
  const body = { unit: rt.unit, lods: rt.lods.map((l) => l.v), bake: rt.tex, texture: rt.tex ? (rt.texSize || 0) : 0, prefer: rt.prefer };
  const r = await api(rtApi(), { method: 'POST', body: JSON.stringify(body) });
  if (go) go.disabled = false;
  if (!r.ok || !r.body) {
    const err = r.body && r.body.error;
    toast((err && err.message) || tr('save_err'), 5000);
    if (r.status === 409) rtLoad();
    return;
  }
  rt.runs = r.body.runs || [];
  rt.form = false;
  toast(tr('rt_sent'), 2600);
  rtSync();
}
// A ready LOD in the viewer: the same page, the LOD's own file; «Original» brings the task's model back.
async function rtShow(j, run) {
  if (rt.viewing && rt.viewing.url === j.url) return;
  rt.viewing = { url: j.url, target: j.target, unit: run.unit };
  rtSync();
  const bar = $('t4-load');
  try {
    bar.hidden = false; bar.firstElementChild.style.width = '4%';
    await viewer.load(j.url, { rigged: true, intro: 'none', onProgress: (f) => { bar.firstElementChild.style.width = `${Math.round(4 + f * 96)}%`; } });
    modelKey = `lod:${j.url}`;
  } catch (e) { toast(tr('lib_err'), 4000); rt.viewing = null; }
  bar.hidden = true;
  rtSync();
}
function rtShowOriginal() {
  if (!rt.viewing) return;
  rt.viewing = null;
  modelKey = '';
  rtSync();
  if (lastState) render(lastState);
}
function rtDownload(j) {
  if (manifest && manifest.access && manifest.access.allowed === false) { rtClose(); openDrawer('dl'); return; }   // the plan, as for every download
  const a = el('a', { href: j.url, download: '', hidden: true });
  document.body.appendChild(a); a.click(); setTimeout(() => a.remove(), 1000);
}
function rtSwitcher() {                                   // [Original] [LOD 25k] [LOD 10k] beside the button, once a LOD is ready
  const box = $('t4-lods');
  if (!box) return;
  const ready = rtReady();
  box.textContent = '';
  box.hidden = !ready.length;
  if (!ready.length) return;
  box.append(el('button', { type: 'button', class: rt.viewing ? '' : 'on', title: tr('rt_orig_tip'), onclick: rtShowOriginal }, tr('rt_orig')));
  for (const l of ready.slice(0, 4)) {
    const on = rt.viewing && rt.viewing.url === l.url;
    box.append(el('button', { type: 'button', class: on ? 'on' : '', title: tr('rt_lod_tip', { t: rtFmt(l.tris || l.target), v: rtFmt(l.verts || 0) }),
      onclick: () => rtShow(l, { unit: l.unit }) }, fmtN(l.tris || l.target)));
  }
}
function rtOpen() {
  if (!rt.src) return;
  rt.open = true;
  rt.form = false;
  rtLoad();
  if (!rt.lods.length) rtDefault();
  $('t4-rt').hidden = false;
  $('t4-retopo').classList.add('on');
  rtRender();
}
function rtClose() { rt.open = false; $('t4-rt').hidden = true; $('t4-retopo').classList.remove('on'); }
function rtModel(info, topo) {                            // called with the model's numbers; shows the button
  const b = $('t4-retopo');
  if (!b || !RT_ON) return;
  if (rt.viewing) { if (rt.open) rtRender(); return; }    // a LOD is on screen: the source's numbers stay the original's
  rt.src = { tris: info.tris, verts: info.verts, rigged: !!info.rigged, kind: topo && topo.kind !== 'none' ? topo.kind : (rt.src && rt.src.kind) || '' };
  b.title = tr('rt_btn_tip');
  if (rt.runs == null) { rt.runs = []; rtLoad(); } else rtSync();
}
if ($('t4-retopo')) {
  $('t4-retopo').onclick = () => (rt.open ? rtClose() : rtOpen());
  addEventListener('keydown', (e) => { if (e.key === 'Escape' && rt.open) rtClose(); });
  document.addEventListener('pointerdown', (e) => {
    if (rt.open && !e.target.closest('#t4-rt') && !e.target.closest('#t4-retopo')) rtClose();
  });
}

// ------------------------------------------------------------------ Texture Painter (owner 2026-11-30), paint.js
// The button stands beside Retopology; the tool itself is built on the first click. Shown with ?paint=1 until the owner
// has looked at it.
const PT_ON = params.get('paint') !== '0';              // open to everyone (owner 2026-11-30: «а где пейнтер?»); ?paint=0 hides it
let painter = null;
const pt = { canSave: false, pending: null };              // the task's saved painting: who may save, and its load in flight
function ptModel(info) {
  const b = $('t4-paint');
  if (!b) return;
  if (painter && painter.active) painter.close();          // another model came in: the painter's canvases were the old one's
  b.hidden = !(PT_ON && info.tex && info.tex.textures > 0);
  const w = painterText(LANG);
  b.title = w.tip;
  b.lastElementChild.textContent = w.title;
  // the owner's saved painting belongs to the task's own model, not to a retopology LOD shown in its place
  pt.canSave = false;
  pt.pending = (UUID.test(taskId) && !rt.viewing && info.tex && info.tex.textures > 0)
    ? loadSavedPaint(viewer, taskId).then((r) => { pt.canSave = r.canSave; }).catch(() => {}) : null;
}
if ($('t4-paint')) {
  $('t4-paint').onclick = async () => {
    if (pt.pending) await pt.pending;                       // the saved maps are in before the first stroke
    if (!painter) {
      painter = createPainter({ viewer, stage: $('t4-stage'), lang: LANG, toast, el,
        store: { url: `/api/t4/paint/${encodeURIComponent(taskId)}`, canSave: () => pt.canSave && !rt.viewing, gate: paintGate }, onState: (on) => {
        $('t4-paint').classList.toggle('on', on);
        document.body.classList.toggle('t4-paint-open', on);
        if (on) scrollTo(0, 0);                             // the whole stage in view; the page stays put while painting
        if (on && rt.open) rtClose();
      } });
    }
    painter.toggle();
  };
}

// The task's view is kept on the server (GET / PUT /api/t4/view/<task>): the owner's clicks are saved, everyone who
// opens the link sees the model the way the owner left it.
function snapshot() {
  return { v: 1, look: viewer.look, lights: viewer.lights, ch: viewer.channels, tex: view.tex, bones: bonesOn, mode, tpose: viewer.rest, wire: viewer.wire,
    ao: !!(viewer.tex.aoBaked || view.wantAo) };
}
function saveSoon() {
  if (!view.canSave || !UUID.test(taskId)) return;
  clearTimeout(view.timer);
  view.timer = setTimeout(() => { api(`/api/t4/view/${encodeURIComponent(taskId)}`, { method: 'PUT', body: JSON.stringify(snapshot()) }); }, 700);
}
function applyView(v) {
  if (!v || typeof v !== 'object') return;
  if (!params.get('look') && viewer.looks.includes(v.look)) setLook(v.look, false);
  for (const k of LTS) if (v.lights && Number.isFinite(Number(v.lights[k]))) viewer.setLight(k, Number(v.lights[k]));
  for (const k of CHS) if (v.ch && Number.isFinite(Number(v.ch[k]))) viewer.setChannel(k, Number(v.ch[k]));
  if (Number(v.tex) > 0) { view.tex = Number(v.tex); viewer.setTexSize(view.tex); }
  if (v.bones === true && !bonesOn) { bonesOn = true; viewer.setBones(true); $('t4-bones').classList.add('on'); }
  if (v.mode === 'weights') setMode('weights');
  if (v.tpose === true) viewer.setRest(true);
  if (v.wire === true) setWire(true);
  if (v.ao === true) { view.wantAo = true; if (viewer.hasModel && !viewer.tex.aoMap) bakeAo(true); }
  syncShader(); syncLights();
}
async function loadView() {
  if (!UUID.test(taskId)) return;
  const r = await api(`/api/t4/view/${encodeURIComponent(taskId)}`);
  if (!r.ok || !r.body) return;
  view.canSave = !!r.body.can_save;
  applyView(r.body.settings);
}

function modelOf(v, stamp) {
  if (!v) return null;
  const p = v.params || {};
  const bust = stamp ? `&rr=${encodeURIComponent(stamp)}` : '';
  if (v.kind === 'mt-run' && RUN.test(String(p.run || ''))) {
    return v.rigged
      ? { url: `/api/mt/files/${p.run}/rig/rigged.glb${bust ? `?${bust.slice(1)}` : ''}`, rigged: true, key: `${p.run}:rig:${v.revision || ''}:${stamp || ''}`, rig: `/api/mt/files/${p.run}/rig/rig.json${bust ? `?${bust.slice(1)}` : ''}` }
      : { url: `/api/mt/files/${p.run}/proj/model.glb`, rigged: false, key: `${p.run}:src` };   // the original files (owner 2026-11-29: no light copies)
  }
  if (v.kind === 'legacy') return { url: `/api/task-viewer/${taskId}/files/task/rig/rigged.glb`, rigged: true, key: `legacy:${v.revision || ''}` };
  return null;
}
// The centre-of-stage loading card (owner 2026-12-03: an empty page with no word about its state is not acceptable).
// It shows from the first moment until a model is on screen: what is happening, how much is downloaded, and a retry
// button when the load failed.
const LD = { el: null, t0: 0, tick: 0, got: 0, at: 0, speed: 0 };
const LDT = {
  open: ['Opening the task…', 'Открываем задачу…'], dl: ['Downloading the model', 'Загрузка модели'],
  prep: ['Preparing the model: geometry and textures…', 'Подготовка модели: геометрия и текстуры…'],
  big: ['A large model: this can take a minute', 'Большая модель: это может занять около минуты'],
  left: ['left', 'осталось'], sec: ['s', 'с'], mb: ['MB', 'МБ'],
  fail: ['The model did not load', 'Модель не загрузилась'], retry: ['Try again', 'Повторить'],
  failnote: ['Check the connection and try again.', 'Проверьте соединение и повторите.'],
};
const ldt = (k) => LDT[k][LANG === 'ru' ? 1 : 0];
function ldBox() {
  if (LD.el) return LD.el;
  const css = document.createElement('style');
  css.textContent = '.t4-ld{position:absolute;left:50%;top:50%;transform:translate(-50%,-50%);z-index:19;width:min(340px,calc(100vw - 48px));padding:18px 20px;border-radius:14px;background:rgba(18,24,34,.86);border:1px solid rgba(255,255,255,.09);backdrop-filter:blur(8px);text-align:center;pointer-events:auto}'
    + '.t4-ld-spin{width:34px;height:34px;margin:0 auto 12px;border-radius:50%;border:3px solid rgba(255,255,255,.12);border-top-color:var(--acc);animation:t4ldspin .9s linear infinite}'
    + '.t4-ld.fail .t4-ld-spin{animation:none;border-color:var(--bad)}'
    + '@keyframes t4ldspin{to{transform:rotate(360deg)}}'
    + '.t4-ld b{display:block;font-weight:600;font-size:15px;color:var(--txt)}.t4-ld span{display:block;margin-top:5px;color:var(--dim);font-size:13px;font-variant-numeric:tabular-nums;min-height:17px}'
    + '.t4-ld-bar{height:4px;margin-top:12px;border-radius:3px;background:rgba(255,255,255,.1);overflow:hidden}.t4-ld-bar i{display:block;height:100%;width:0;background:var(--acc);transition:width .25s}'
    + '.t4-ld-bar.run i{width:35%;animation:t4ldrun 1.2s ease-in-out infinite}@keyframes t4ldrun{0%{margin-left:-35%}100%{margin-left:100%}}'
    + '.t4-ld button{margin-top:12px;height:32px;padding:0 14px;border-radius:9px;border:0;background:var(--acc);color:var(--acc-ink);font:inherit;font-weight:600;cursor:pointer}';
  document.head.append(css);
  const box = document.createElement('div');
  box.className = 't4-ld'; box.setAttribute('role', 'status'); box.setAttribute('aria-live', 'polite'); box.hidden = true;
  box.innerHTML = '<div class="t4-ld-spin"></div><b></b><span></span><div class="t4-ld-bar"><i></i></div><span></span>';
  $('t4-stage').append(box);
  LD.el = box;
  return box;
}
// phase: 'open' | 'dl' | 'prep' | 'fail' | '' (hide); f = downloaded fraction, got / total in bytes
function ldShow(phase, f, got, total, retry) {
  const box = ldBox();
  if (!phase) { box.hidden = true; clearInterval(LD.tick); LD.tick = 0; LD.t0 = 0; return; }
  if (!LD.t0) { LD.t0 = Date.now(); LD.got = 0; LD.at = LD.t0; LD.speed = 0; }
  const [, title, sub, bar, hint] = box.children;
  box.classList.toggle('fail', phase === 'fail');
  box.querySelectorAll('button').forEach((b) => b.remove());
  title.textContent = ldt(phase);
  bar.hidden = phase === 'fail';
  bar.classList.toggle('run', phase !== 'dl' || !total);
  if (phase === 'dl') {
    const now = Date.now();
    if (got && now - LD.at > 700) { const v = (got - LD.got) / ((now - LD.at) / 1000); LD.speed = LD.speed ? LD.speed * 0.6 + v * 0.4 : v; LD.got = got; LD.at = now; }
    const mb = (n) => (n / 1048576).toFixed(n < 104857600 ? 1 : 0);
    const eta = LD.speed > 0 && total ? Math.ceil((total - got) / LD.speed) : 0;
    sub.textContent = total ? `${Math.round(f * 100)}% · ${mb(got)} / ${mb(total)} ${ldt('mb')}${eta > 1 ? ` · ${ldt('left')} ~${eta} ${ldt('sec')}` : ''}` : '';
    bar.firstElementChild.style.width = total ? `${Math.round(f * 100)}%` : '';
  } else { sub.textContent = phase === 'fail' ? ldt('failnote') : ''; bar.firstElementChild.style.width = ''; }
  hint.textContent = phase !== 'fail' && Date.now() - LD.t0 > 12000 ? ldt('big') : '';
  if (phase === 'fail' && retry) { const b = document.createElement('button'); b.type = 'button'; b.textContent = ldt('retry'); b.onclick = retry; box.append(b); }
  box.hidden = false;
  if (!LD.tick && phase !== 'fail') LD.tick = setInterval(() => { if (!box.hidden && Date.now() - LD.t0 > 12000 && !box.classList.contains('fail')) hint.textContent = ldt('big'); }, 2000);
}
// The browser can take the 3D context away (video memory ran out, the driver restarted, the tab slept): the canvas
// goes empty while everything else on the page looks ready (owner 2026-12-03). Say so, restore, offer a reload.
LDT.gl = ['The browser reset the 3D graphics — restoring the scene…', 'Браузер сбросил 3D-графику — восстанавливаем сцену…'];
LDT.glfail = ['The 3D view stopped', '3D-просмотр остановился'];
LDT.glnote = ['The browser took the graphics memory away (a heavy model or a busy video card). Reload the page; closing other 3D tabs and programs helps.',
  'Браузер отобрал видеопамять (тяжёлая модель или занятая видеокарта). Перезагрузите страницу; помогает закрыть другие 3D-вкладки и программы.'];
LDT.reload = ['Reload the page', 'Перезагрузить страницу'];
const GLW = { lost: false, timer: 0, sent: false };
function glLost(why) {
  if (GLW.lost) return;
  GLW.lost = true;
  if (!GLW.sent) { GLW.sent = true; try { funnel('viewer_context_lost', { props: { why: String(why || ''), tris: (viewer.internals.renderer.info.render || {}).triangles || 0 } }); } catch (e) { /* the report is best effort */ } }
  ldShow('open'); LD.el.children[1].textContent = ldt('gl');
  clearTimeout(GLW.timer);
  GLW.timer = setTimeout(() => {
    if (!GLW.lost) return;
    ldShow('fail', 0, 0, 0, () => location.reload());
    LD.el.children[1].textContent = ldt('glfail'); LD.el.children[2].textContent = ldt('glnote');
    const b = LD.el.querySelector('button'); if (b) b.textContent = ldt('reload');
  }, 6000);
}
function glBack() {
  if (!GLW.lost) return;
  GLW.lost = false; clearTimeout(GLW.timer);
  if (!modelBusy) ldShow('');
  try { viewer.internals.redraw(); } catch (e) { /* no model yet */ }
}
function glWatch() {
  let cv = null, gl = null;
  try { cv = viewer.internals.renderer.domElement; gl = viewer.internals.renderer.getContext(); } catch (e) { return; }
  cv.addEventListener('webglcontextlost', (e) => { e.preventDefault(); glLost('event'); });
  cv.addEventListener('webglcontextrestored', () => setTimeout(glBack, 60));
  setInterval(() => { const lost = gl.isContextLost(); if (lost && !GLW.lost) glLost('poll'); else if (!lost && GLW.lost) glBack(); }, 2000);
}
glWatch();
async function showModel(v, finished, stamp) {
  const m = modelOf(v, stamp);
  const pic = $('t4-picture');
  if (v && v.kind === 'picture' && v.params && /^(https?:\/\/|\/)/.test(String(v.params.picture || ''))) {
    if (pic.dataset.src !== v.params.picture) { pic.dataset.src = v.params.picture; pic.src = v.params.cutout || v.params.picture; }
    pic.hidden = false;
  } else if (m) pic.hidden = true;
  if (!m && !viewer.hasModel && !modelBusy) ldShow('');   // nothing to load yet (queued, processing, a picture): the status pill speaks
  if (!m || modelBusy || rt.viewing || stampBusy) return;
  if (m.rigged && /^\/api\/mt\/files\//.test(m.url)) {
    stampBusy = true;
    let fv = '';
    try { fv = await fileStamp(m.url); } finally { stampBusy = false; }
    if (fv) {
      const add = (u) => `${u}${u.includes('?') ? '&' : '?'}fv=${fv}`;
      m.url = add(m.url); if (m.rig) m.rig = add(m.rig); m.key = `${m.key}:${fv}`;
    }
    if (modelBusy) return;
  }
  if (m.key === modelKey) return;
  modelBusy = true;
  const seenKey = `t4seen:${m.key}`;
  let seen = false;
  try { seen = sessionStorage.getItem(seenKey) === '1'; } catch (e) { /* private mode */ }
  const reduce = window.matchMedia && matchMedia('(prefers-reduced-motion: reduce)').matches;
  const wasSource = modelKey.endsWith(':src');
  const intro = !m.rigged ? 'none' : (seen || reduce) ? 'none' : (wasSource ? 'full' : 'fast');
  const bar = $('t4-load');
  try {
    const first = !viewer.hasModel;
    if (first) { bar.hidden = false; bar.firstElementChild.style.width = '4%'; ldShow('dl', 0, 0, 0); }
    if (m.rig) {                                          // the rig says where the character faces: the camera stands in front
      const doc = await Promise.race([api(m.rig), new Promise((res) => setTimeout(() => res(null), 2500))]);
      const fa = doc && (doc.forward_axis || (doc.body && doc.body.forward_axis));   // rig.json keeps it at the top level
      if (fa) viewer.setFront(String(fa));
    }
    loadingKey = m.key;
    await viewer.load(m.url, { rigged: m.rigged, intro, onProgress: (f, got, total) => {
      bar.firstElementChild.style.width = `${Math.round(4 + f * 96)}%`;
      if (first) { $('t4-status').hidden = true; ldShow(f >= 1 ? 'prep' : 'dl', f, got, total); }
      else if (finished) setStatus('work', tr('loading'), `${Math.round(f * 100)}%`, null);
    } });
    if (first) ldShow('');
    modelKey = m.key;
    if (m.rigged) riggedShown = true;
    if (finished && lastState) { lastStatus = ''; render(lastState); }
    try { if (m.rigged) sessionStorage.setItem(seenKey, '1'); } catch (e) { /* private mode */ }
  } catch (e) {
    if (finished && m.rigged) console.warn('model load failed', e);
    if (!viewer.hasModel && !(e && e.name === 'AbortError')) {
      $('t4-status').hidden = true;
      ldShow('fail', 0, 0, 0, () => { ldShow('open'); setTimeout(() => { if (lastState) showModel(lastState.viewer, finished, stamp); else poll(); }, 50); });
    }
  } finally { bar.hidden = true; modelBusy = false; }
}

// ------------------------------------------------------------------ state
let timer = 0, fails = 0, lastStatus = '', nearDoneAt = 0, riggedShown = false;
// owner 2026-12-05 («статус Rigging дошел до 100, но визуализация воксельная отображается и ничего не меняется? нет
// статуса и непонятно что происходит»): the server's progress reaches 1.0 after the first quick rig and its check, the
// full rig, the parts and the final checks still run for minutes. While the task is processing the page never says
// 100 %: it names the last steps and counts their time; once the task is finished it says the rig is loading until the
// rigged model is on screen, and asks the server every 3 s instead of every 45 s.
document.head.append(Object.assign(document.createElement('style'), { textContent: '.t4-st-bar.busy i{animation:t4stp 1.4s ease-in-out infinite}@keyframes t4stp{50%{opacity:.3}}' }));
let rigWaits = 0, stallP = -1, stallAt = Date.now(), stampBusy = false;
// owner 2026-12-05 («я подвинул кости вручную и нажал Rerig, страница обновилась но абсолютно ничего не произошло»):
// a re-rig or a re-skin replaces rig/rigged.glb in place and the file is cached for an hour, so the page showed the
// old rig. The file's own version (its ETag) goes into the address: a changed rig is loaded, also without a reload.
const stampCache = new Map();
async function fileStamp(url) {
  const c = stampCache.get(url);
  if (c && Date.now() - c.t < 20000) return c.v;
  let v = '';
  try {
    const r = await Promise.race([fetch(url, { method: 'HEAD', cache: 'no-store', credentials: 'same-origin' }), new Promise((res) => setTimeout(() => res(null), 3000))]);
    if (r && r.ok) v = String(r.headers.get('etag') || r.headers.get('last-modified') || '').replace(/[^0-9a-zA-Z]/g, '').slice(0, 16);
  } catch (e) { /* the plain address then */ }
  stampCache.set(url, { t: Date.now(), v });
  return v;
}
const mmss = (ms) => { const t = Math.max(0, Math.round(ms / 1000)); return `${Math.floor(t / 60)}:${String(t % 60).padStart(2, '0')}`; };
function setStatus(kind, title, sub, pct) {
  const el = $('t4-status');
  el.hidden = !title;
  el.dataset.kind = kind;
  $('t4-st-title').textContent = title || '';
  $('t4-st-sub').textContent = sub || '';
  const bar = $('t4-st-bar');
  bar.hidden = pct == null;
  if (pct != null) bar.firstElementChild.style.width = `${Math.max(2, Math.min(100, Math.round(pct * 100)))}%`;
}
function stageText(s) {
  if (String(s.sub_key || '') === 'wrapup') return tr('s_wrapup');
  const k = `s_${s.stage_key || ''}`;
  return T[k] ? tr(k) : tr('s_running');
}
function render(s) {
  lastState = s;
  if (typeof s.is_public === 'boolean' && s.is_public !== isPublic) { isPublic = s.is_public; syncOwner(); }
  const status = String(s.status || '');
  const finished = status === 'done' || status === 'needs_review';
  if (!document.getElementById('task-seo-heading') && s.title) $('t4-name').textContent = s.title;
  if (status === 'created') setStatus('work', tr('queued'), s.queue && s.queue.ahead > 0 ? tr('ahead', { n: String(s.queue.ahead) }) : tr('next'), 0.02);
  else if (status === 'processing') {
    const eta = Number(s.eta_s) > 0 ? ` · ~${Math.ceil(Number(s.eta_s) / 60)} min` : '';
    const p = Number(s.progress || 0);
    if (p >= 0.97) {
      if (!nearDoneAt) nearDoneAt = Date.now();
      setStatus('work', tr('finishing'), mmss(Date.now() - nearDoneAt), 0.97);
      $('t4-st-bar').classList.add('busy');
    } else {
      nearDoneAt = 0;
      if (Math.abs(p - stallP) > 0.004) { stallP = p; stallAt = Date.now(); }
      const still = Date.now() - stallAt;                 // the number stands: a clock shows the page is alive
      $('t4-st-bar').classList.toggle('busy', still > 10000);
      setStatus('work', stageText(s), `${Math.round(p * 100)}%${still > 10000 ? ` · ${mmss(still)}` : eta}`, p);
    }
  } else if (status === 'error') setStatus('fail', tr('failed'), '', null);
  else if (finished) {                                   // done or needs_review: the customer sees a ready rig either way
    const mm = modelOf(s.viewer, '');
    $('t4-st-bar').classList.remove('busy');
    if (mm && mm.rigged && !riggedShown && viewer.hasModel) setStatus('work', tr('rig_loading'), '', null);   // the preview is still on screen
    else { if (viewer.hasModel) setStatus('ok', tr('ready'), '', null); setTimeout(() => { if ($('t4-status').dataset.kind === 'ok') $('t4-status').hidden = true; }, 4000); } }
  if (s.viewer && s.viewer.kind === 'picture' && !finished && status !== 'error') setStatus('work', tr('picture'), `${Math.round(Number(s.progress || 0) * 100)}%`, Number(s.progress || 0));
  // the rig is rebuilt with today's pipeline when its version is behind (re-rig on open): say so, then show the new rig
  const rr = (s.rig_version && s.rig_version.rerig) || {};
  const rerigBusy = finished && (rr.state === 'queued' || rr.state === 'running');
  if (rerigBusy) setStatus('work', tr('rerig'), rr.state === 'queued' ? tr('queued') : '', null);
  showModel(s.viewer, finished, rr.state === 'done' ? String(rr.finished_at || rr.version || '') : '');
  if (finished && lastStatus !== status) loadManifest();
  lastStatus = status;
  const waitRig = finished && !riggedShown && viewer.hasModel && !!(modelOf(s.viewer, '') || {}).rigged && ++rigWaits <= 40;
  return (status === 'created' || status === 'processing') ? 2500 : (status === 'error' ? 0 : (waitRig ? 3000 : (rerigBusy ? 6000 : 45000)));
}
async function poll() {
  clearTimeout(timer);
  const r = await api(`/api/task/${encodeURIComponent(taskId)}/v3-view`);
  if (r.status === 404) { ldShow(''); setStatus('fail', tr('missing'), '', null); return; }
  let next = 0;
  if (r.ok && r.body) { fails = 0; next = render(r.body); } else { fails += 1; next = Math.min(60000, 2000 * 2 ** Math.min(fails, 5)); }
  if (next > 0) timer = setTimeout(poll, next);
}

// ------------------------------------------------------------------ downloads
const TARGETS = [
  { id: 'unity', name: 'Unity', ext: 'FBX' }, { id: 'unreal', name: 'Unreal Engine', ext: 'FBX' },
  { id: 'blender', name: 'Blender', ext: 'BLEND' }, { id: 'glb', name: 'glTF', ext: 'GLB' },
];
let drawerOpen = false, drawerMode = 'dl', pending = null, job = null, payWatch = 0, paywallSeen = false;
let isPublic = true, ownAction = '', delTimer = 0;       // the owner's panel: private mode and delete (below)
const intentSent = new Set();
function el(tag, props, ...kids) {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(props || {})) { if (k === 'class') n.className = v; else if (k.startsWith('on')) n[k] = v; else if (v != null && v !== false) n.setAttribute(k, v === true ? '' : v); }
  for (const kid of kids) if (kid != null) n.append(kid);
  return n;
}
async function loadManifest() {
  if (!UUID.test(taskId)) return null;
  const r = await api(`/api/task/${encodeURIComponent(taskId)}/downloads-v3`);
  if (r.ok && r.body) {
    manifest = r.body;
    const cat = manifest.category || {};
    if (cat.what && !document.getElementById('task-seo-heading') && !(lastState && lastState.title)) $('t4-name').textContent = cat.what;
    const chip = $('t4-cat');
    chip.hidden = !cat.category || cat.category === 'unknown';
    chip.textContent = cat.category || '';
    chip.title = tr('tip_cat', { c: cat.category || '' });
    syncOwner();
    if (drawerOpen) renderDrawer();
  }
  return manifest;
}
function openDrawer(mode) {
  drawerOpen = true;
  drawerMode = mode === 'own' ? 'own' : mode === 'lib' ? 'lib' : 'dl';
  $('t4-drawer-title').textContent = tr(drawerMode === 'own' ? 'own_title' : drawerMode === 'lib' ? 'lib_title' : 'dl_title');
  $('t4-drawer').hidden = false;
  document.body.classList.add('t4-drawer-open');
  document.body.classList.toggle('t4-lib-open', drawerMode === 'lib');
  renderDrawer();
  loadManifest();
}
function closeDrawer() { drawerOpen = false; $('t4-drawer').hidden = true; document.body.classList.remove('t4-drawer-open', 't4-lib-open'); }
function notifyIntent(target, locked) {
  const k = `${target}:${locked}`;
  if (intentSent.has(k)) return;
  intentSent.add(k);
  api(`/api/task/${encodeURIComponent(taskId)}/purchase-intent`, { method: 'POST', body: JSON.stringify({ source: `t4 ${target}${locked ? ' · paywall' : ' · download'}` }) });
}
// Owner 2026-11-30: saving the painted textures in the task and downloading them is part of the plan, like the
// downloads; every press of the two buttons is reported to Telegram (purchase-intent, once per button per page view).
async function paintGate(kind) {
  const ok = (m) => !!(m && m.access && m.access.allowed);
  let m = manifest || await loadManifest();
  if (!ok(m)) m = await loadManifest();                     // paid a minute ago in another tab
  const allowed = ok(m);
  notifyIntent(`painter ${kind}`, !allowed);
  funnel('painter_click', { props: { kind, ...(allowed ? {} : { locked: true }) } });
  if (allowed) return true;
  openDrawer('dl');
  toast(tr('pt_pay'), 5200);
  setTimeout(() => {
    const pay = document.querySelector('.t4-pay');
    if (pay) { pay.classList.remove('pulse'); void pay.offsetWidth; pay.classList.add('pulse'); pay.scrollIntoView({ block: 'nearest' }); }
  }, 60);
  return false;
}
function watchPayment() {
  clearInterval(payWatch);
  const check = async () => {
    const m = await loadManifest();
    const a = (m && m.access) || {};
    if (drawerMode === 'own' ? (a.subscription_active || a.admin) : a.allowed) {
      clearInterval(payWatch); payWatch = 0;
      funnel('purchase', { value: Number(m.plan && m.plan.price_usd) || 20, currency: 'USD', props: { plan: 'unlimited_monthly' } });
      renderDrawer();
      if (drawerMode !== 'own' && pending) startExport(pending);
    }
  };
  payWatch = setInterval(check, 5000);
  addEventListener('focus', check, { once: true });
}
function paywall(access, plan) {
  const box = el('div', { class: 't4-pay' });
  if (!paywallSeen) { paywallSeen = true; funnel('paywall_view', { once: access.reason || 'paywall', props: { reason: access.reason || '' } }); }
  if (access.reason === 'signin_required') {
    box.append(el('p', {}, tr('dl_signin')),
      el('a', { class: 't4-btn primary wide', href: plan.login_url, onclick: () => funnel('sign_up_prompt', {}) }, tr('dl_signin_go')));
    return box;
  }
  if (access.reason === 'not_owner') {
    box.append(el('p', {}, tr('dl_notowner')), el('button', { class: 't4-btn primary wide', onclick: () => $('t4-file').click() }, `⬆ ${tr('b_new')}`));
    return box;
  }
  const wait = el('p', { class: 't4-wait', hidden: true }, tr('dl_wait'));
  const price = `$${Number(plan.price_usd).toFixed(plan.price_usd % 1 ? 2 : 0)}`;
  const sub = el('a', { class: 't4-btn primary wide t4-plan', href: plan.checkout_url, target: '_blank', rel: 'noopener',
    onclick: () => { wait.hidden = false; funnel('checkout_start', { props: { plan: 'unlimited_monthly' } }); watchPayment(); } },
    el('b', {}, tr('dl_sub')),
    el('span', {}, plan.offer && plan.offer.active ? el('s', {}, `$${Number(plan.list_price_usd).toFixed(0)}`) : null, ` ${price} ${tr('dl_month')}`));
  box.append(el('p', {}, tr('dl_free')), sub);
  if (plan.pack) {
    box.append(el('a', { class: 't4-btn wide t4-plan', href: plan.pack.checkout_url, target: '_blank', rel: 'noopener',
      onclick: () => { wait.hidden = false; funnel('checkout_start', { props: { plan: 'task_pack' } }); watchPayment(); } },
      el('b', {}, tr('dl_pack', { n: String(plan.pack.tasks) })), el('span', {}, `$${Number(plan.pack.price_usd).toFixed(0)}`)));
  }
  if (access.can_unlock) {
    box.append(el('button', { class: 't4-btn wide', onclick: async (e) => {
      e.currentTarget.disabled = true;
      const r = await api(`/api/task/${encodeURIComponent(taskId)}/unlock-v3`, { method: 'POST', body: '{}' });
      if (r.ok && r.body && r.body.access && r.body.access.allowed) {
        funnel('purchase', { value: 0, currency: 'USD', props: { plan: 'task_unlock' } });
        manifest = r.body; renderDrawer(); if (pending) startExport(pending);
      } else e.currentTarget.disabled = false;
    } }, tr('dl_unlock', { n: String(access.unlock_cost || 10) })));
  }
  box.append(wait);
  return box;
}
// Owner 2026-11-17: the task's owner gets two buttons, «private» and «delete». Both are part of the subscription: without
// one a click opens this panel with the explanation and the plan. PATCH / DELETE /api/my/tasks/<id>, POST …/restore.
function ownerOf() {
  const a = (manifest && manifest.access) || {};
  // access.owner = may change the task (everyone in a public task, 2026-12-08); task_owner = its real owner
  return { owner: !!((a.task_owner !== undefined ? a.task_owner : a.owner) || a.admin), paid: !!(a.subscription_active || a.admin), signedIn: !!a.signed_in };
}
function syncOwner() {
  const lock = $('t4-private'), del = $('t4-delete');
  const show = ownerOf().owner && UUID.test(taskId);
  lock.hidden = del.hidden = !show;
  document.body.classList.toggle('t4-own-bar', show);
  lock.classList.toggle('on', !isPublic);
  lock.title = tr(isPublic ? 'b_private' : 'b_public');
  lock.setAttribute('aria-label', lock.title.split('\n')[0]);
  lock.setAttribute('aria-pressed', isPublic ? 'false' : 'true');
}
function openOwn(action) { ownAction = action; openDrawer('own'); }
async function togglePrivate() {
  if (isPublic && !ownerOf().paid) { openOwn('private'); return; }
  const r = await api(`/api/my/tasks/${encodeURIComponent(taskId)}`, { method: 'PATCH', body: JSON.stringify({ is_public: !isPublic }) });
  if (r.ok && r.body) { isPublic = r.body.is_public !== false; syncOwner(); toast(tr(isPublic ? 'now_public' : 'now_private')); }
  else if (r.status === 402) openOwn('private');
  else toast(tr('save_err'), 4000);
}
async function doDelete(e) {
  const btn = e.currentTarget;
  btn.disabled = true;
  const base = `/api/my/tasks/${encodeURIComponent(taskId)}`;
  const r = await api(base, { method: 'DELETE' });
  if (!r.ok) {
    const code = r.body && r.body.detail && r.body.detail.error_string;
    if (r.status === 402) { await loadManifest(); renderDrawer(); return; }   // the subscription ended meanwhile
    toast(tr(code === 'task_busy' ? 'del_busy' : 'save_err'), 4000);
    btn.disabled = false;
    return;
  }
  let left = Number(r.body && r.body.undo_seconds) || 10;
  const text = el('p', { class: 't4-muted' });
  const undo = el('button', { class: 't4-btn wide', onclick: async () => {
    clearInterval(delTimer); delTimer = 0;
    const u = await api(`${base}/restore`, { method: 'POST' });
    if (u.ok && u.body) { isPublic = u.body.is_public !== false; syncOwner(); }
    closeDrawer();
  } }, tr('del_undo'));
  const body = $('t4-drawer-body');
  body.innerHTML = '';
  body.append(text, undo);
  const tick = () => {
    text.textContent = tr('del_wait', { n: String(Math.max(0, left)) });
    if (left-- <= 0) { clearInterval(delTimer); location.href = '/my'; }
  };
  delTimer = setInterval(tick, 1000);
  tick();
}
function renderOwn(body) {
  const o = ownerOf(), plan = manifest.plan || {};
  if (o.paid && ownAction === 'private') { closeDrawer(); togglePrivate(); return; }   // paid a moment ago: finish the click
  if (o.paid) {                                           // delete: one confirmation, then the server's undo window
    body.append(el('p', { class: 't4-muted' }, tr('del_ask')),
      el('div', { class: 't4-own' }, el('button', { class: 't4-btn wide danger', onclick: doDelete }, tr('del_yes')),
        el('button', { class: 't4-btn wide', onclick: closeDrawer }, tr('del_no'))));
    return;
  }
  funnel('paywall_view', { once: 'privacy', props: { reason: `privacy_${ownAction}` } });
  const box = el('div', { class: 't4-own' }, el('p', {}, tr('own_sub')), el('p', { class: 't4-muted' }, tr('own_public')));
  if (!o.signedIn) {
    box.append(el('a', { class: 't4-btn primary wide', href: `/auth/login?next=${encodeURIComponent(location.pathname + location.search)}`,
      onclick: () => funnel('sign_up_prompt', {}) }, tr('dl_signin_go')));
  } else if (plan.checkout_url) {
    const wait = el('p', { class: 't4-wait', hidden: true }, tr('own_wait'));
    const price = `$${Number(plan.price_usd).toFixed(plan.price_usd % 1 ? 2 : 0)}`;
    box.append(el('a', { class: 't4-btn primary wide t4-plan', href: String(plan.checkout_url).replace('source=task_download', 'source=task_privacy'), target: '_blank', rel: 'noopener',
      onclick: () => { wait.hidden = false; funnel('checkout_start', { props: { plan: 'unlimited_monthly', reason: `privacy_${ownAction}` } }); watchPayment(); } },
      el('b', {}, tr('own_plan')), el('span', {}, `${price} ${tr('dl_month')}`)), wait);
  }
  body.append(box);
}
function renderDrawer() {
  const body = $('t4-drawer-body');
  if (delTimer) return;                                   // the delete countdown owns the panel
  body.innerHTML = '';
  if (!manifest) { body.append(el('p', { class: 't4-muted' }, '…')); return; }
  if (drawerMode === 'own') { renderOwn(body); return; }
  if (drawerMode === 'lib') { renderLib(body); return; }
  if (!manifest.available && manifest.legacy_url) {       // a task of the old pipeline: its files are on the classic page
    body.append(el('a', { class: 't4-btn primary wide', href: manifest.legacy_url, onclick: () => funnel('download_click', { props: { target: 'classic' } }) }, tr('dl_classic')));
    return;
  }
  if (!manifest.available) { body.append(el('p', { class: 't4-muted' }, tr('dl_notready'))); return; }
  const access = manifest.access || {}, opts = manifest.options || {};
  const grid = el('div', { class: 't4-targets' });
  for (const t of TARGETS) {
    if (opts.targets && !opts.targets.includes(t.id)) continue;
    grid.append(el('button', { class: `t4-target${access.allowed ? '' : ' locked'}`, 'data-target': t.id, onclick: () => chooseTarget(t.id) },
      el('b', {}, t.name), el('span', {}, t.ext)));
  }
  body.append(grid);
  const row = el('div', { class: 't4-opts' });
  if (opts.clips) row.append(el('label', {}, el('input', { type: 'checkbox', id: 't4-o-anim', checked: true }), ` ${tr('dl_anim')}`));
  if (opts.mixamo) row.append(el('label', {}, el('input', { type: 'checkbox', id: 't4-o-mixamo' }), ` ${tr('dl_mixamo')}`));
  if (opts.textures && opts.textures.includes('separate')) row.append(el('label', { title: tr('dl_tex_hint') }, el('input', { type: 'checkbox', id: 't4-o-tex', checked: true }), ` ${tr('dl_tex')}`));
  if (row.childNodes.length) body.append(row);
  if (opts.textures && opts.textures.includes('separate')) body.append(el('p', { class: 't4-muted t4-hint' }, tr('dl_tex_hint')));
  body.append(el('div', { class: 't4-job', id: 't4-job', hidden: true }, el('span', { id: 't4-job-text' }), el('i', {}, el('i', { id: 't4-job-fill' }))));
  if (!access.allowed) body.append(paywall(access, manifest.plan || {}));
  else if (manifest.exporter && !manifest.exporter.online) body.append(el('p', { class: 't4-muted' }, tr('dl_offline')));
  if (job) showJob(job.view);
}
// ------------------------------------------------------------------ animation library (2026-11-19)
// Server: GET /api/mt/runs/<run>/animpick?q&tag&lang (the clips this rig can play), .../<clip>/preview.json?k&<options>
// (the clip retargeted onto this rig, built on request), GET / POST /api/mt/runs/<run>/clips (the owner adds a clip).
const lib = { run: '', q: '', tag: '', doc: null, clip: null, busy: 0, canEdit: null, timer: 0,
  loading: '', opts: { head_pitch_deg: 0, elbows_deg: 0, speed: 1, mirror: false, in_place: true } };
const LIB_DEF = { head_pitch_deg: 0, elbows_deg: 0, speed: 1, mirror: false, in_place: true };
function libRun() { const k = String(loadingKey || modelKey || ''), r = k.split(':')[0]; return RUN.test(r) && /:rig:/.test(k) ? r : ''; }
function libQuery() {
  const o = lib.opts, p = [];
  if (o.head_pitch_deg) p.push(`head_pitch_deg=${o.head_pitch_deg}`);
  if (o.elbows_deg) p.push(`elbows_deg=${o.elbows_deg}`);
  if (o.speed !== 1) p.push(`speed=${o.speed}`);
  if (o.mirror) p.push('mirror=1');
  if (o.in_place === false) p.push('in_place=0');
  return p.join('&');
}
async function libLoad() {
  const run = libRun();
  if (!run) return;
  if (lib.run !== run) { lib.run = run; lib.doc = null; lib.clip = null; lib.canEdit = null; }
  const my = ++lib.busy;
  const qs = `lang=${RU ? 'ru' : 'en'}&limit=1000&q=${encodeURIComponent(lib.q)}&tag=${encodeURIComponent(lib.tag)}`;
  const r = await api(`/api/mt/runs/${run}/animpick?${qs}`);
  if (my !== lib.busy) return;
  if (r.ok && r.body) { lib.doc = r.body; if (drawerOpen && drawerMode === 'lib') renderLibList(); }
  if (lib.canEdit === null) {
    const c = await api(`/api/mt/runs/${run}/clips`);
    lib.canEdit = !!(c.ok && c.body && c.body.can_edit);
    if (drawerOpen && drawerMode === 'lib') renderLibTools();
  }
}
async function libPlay(item) {
  if (!item) return;
  lib.clip = item; lib.loading = item.id;
  libMark(); renderLibTools();
  const q = libQuery();
  const url = `/api/mt/runs/${lib.run}/${item.preview}${q ? `&${q}` : ''}`;
  const my = ++lib.busy;
  const r = await fetch(url, { credentials: 'same-origin' }).then(async (x) => ({ ok: x.ok, status: x.status, body: await x.json().catch(() => null) })).catch(() => ({ ok: false, status: 0, body: null }));
  if (my !== lib.busy) return;
  lib.loading = ''; libMark();
  if (r.status === 409) { await libLoad(); const again = lib.doc && lib.doc.items.find((x) => x.id === item.id); if (again && again.preview !== item.preview) libPlay(again); return; }
  if (!r.ok || !r.body) { toast(tr('lib_err')); return; }
  viewer.previewClip(r.body);
}
function libMark() {
  const box = $('t4-lib-list');
  if (!box) return;
  for (const b of box.children) {
    const on = !!lib.clip && b.dataset.id === lib.clip.id;
    b.classList.toggle('on', on); b.classList.toggle('loading', on && lib.loading === lib.clip.id);
    if (on) {                                             // scroll the list only, never the page
      const r = b.getBoundingClientRect(), q = box.getBoundingClientRect();
      if (r.top < q.top) box.scrollTop -= q.top - r.top; else if (r.bottom > q.bottom) box.scrollTop += r.bottom - q.bottom;
    }
  }
}
function libStep(d) {
  const items = (lib.doc && lib.doc.items) || [];
  if (!items.length) return;
  const i = lib.clip ? items.findIndex((x) => x.id === lib.clip.id) : -1;
  const j = i < 0 ? 0 : Math.max(0, Math.min(items.length - 1, i + d));
  if (j !== i) libPlay(items[j]);
}
addEventListener('keydown', (e) => {
  if (!drawerOpen || drawerMode !== 'lib' || e.metaKey || e.ctrlKey || e.altKey) return;
  const t = e.target || {}, tag = (t.tagName || '').toLowerCase(), search = tag === 'input' && t.type === 'search';
  if ((tag === 'input' && !search) || tag === 'textarea') return;
  const d = { ArrowDown: 2, ArrowUp: -2, ArrowRight: 1, ArrowLeft: -1 }[e.key];
  if (d && !(search && Math.abs(d) === 1)) { e.preventDefault(); libStep(d); }
  else if (e.key === 'Enter' && search) { e.preventDefault(); const it = lib.doc && lib.doc.items[0]; if (it) libPlay(it); }
});
function renderLibList() {
  const box = $('t4-lib-list');
  if (!box) return;
  box.innerHTML = '';
  const d = lib.doc;
  const tags = $('t4-lib-tags');
  if (tags && d) {
    tags.innerHTML = '';
    for (const t of d.tags || []) {
      if (!t.count) continue;
      const on = (lib.tag || 'all') === t.id;
      tags.append(el('button', { class: `t4-tag${on ? ' on' : ''}`, type: 'button', onclick: () => { lib.tag = t.id === 'all' ? '' : t.id; libLoad(); } }, `${t.label} ${t.count}`));
    }
    if (lib.q || lib.tag) tags.append(el('span', { class: 't4-libcount' }, tr('lib_count').replace('{n}', d.total)));
  }
  if (!d) { box.append(el('p', { class: 't4-muted' }, '…')); return; }
  if (!d.items.length) { box.append(el('p', { class: 't4-muted' }, tr('lib_empty'))); return; }
  for (const it of d.items) {
    const on = lib.clip && lib.clip.id === it.id;
    const b = el('button', { class: `t4-libitem${on ? ' on' : ''}`, type: 'button', title: it.label || it.name, onclick: () => libPlay(it) },
      el('b', {}, it.label || it.name), el('span', {}, `${Number(it.duration).toFixed(1)}s`));
    b.dataset.id = it.id;
    box.append(b);
  }
}
function libSlider(key, label, min, max, step, fmt) {
  const out = el('span', {}, fmt(lib.opts[key]));
  const input = el('input', { type: 'range', min: String(min), max: String(max), step: String(step), value: String(lib.opts[key]) });
  input.oninput = () => {
    lib.opts[key] = Number(input.value); out.textContent = fmt(lib.opts[key]);
    clearTimeout(lib.timer);
    lib.timer = setTimeout(() => libPlay(lib.clip), 220);
  };
  input.ondblclick = () => { input.value = String(LIB_DEF[key]); input.oninput(); };
  return el('label', { class: 't4-slider' }, el('i', {}, label), input, out);
}
function renderLibTools() {
  const box = $('t4-lib-tools');
  if (!box) return;
  box.innerHTML = '';
  if (!lib.clip) { box.append(el('p', { class: 't4-muted' }, tr('lib_hint')), el('p', { class: 't4-muted t4-keys' }, tr('lib_keys'))); return; }
  const deg = (x) => `${x > 0 ? '+' : ''}${x}°`;
  box.append(el('div', { class: 't4-libhead' },
    el('button', { class: 't4-nav', type: 'button', title: tr('lib_prev'), 'aria-label': tr('lib_prev'), onclick: () => libStep(-1) }, '‹'),
    el('b', { class: 't4-libname', title: lib.clip.label || lib.clip.name }, lib.clip.label || lib.clip.name),
    el('span', { class: 't4-libdur' }, `${Number(lib.clip.duration).toFixed(1)}s`),
    el('button', { class: 't4-nav', type: 'button', title: tr('lib_next'), 'aria-label': tr('lib_next'), onclick: () => libStep(1) }, '›')));
  if (lib.doc && lib.doc.category === 'humanoid') {
    box.append(libSlider('head_pitch_deg', tr('lib_head'), -30, 30, 1, deg), libSlider('elbows_deg', tr('lib_elbows'), -30, 30, 1, deg));
  }
  box.append(libSlider('speed', tr('lib_speed'), 0.5, 2, 0.05, (x) => `×${x.toFixed(2)}`));
  const mir = el('input', { type: 'checkbox', checked: lib.opts.mirror });
  mir.onchange = () => { lib.opts.mirror = mir.checked; libPlay(lib.clip); };
  const inp = el('input', { type: 'checkbox', checked: lib.opts.in_place !== false });
  inp.onchange = () => { lib.opts.in_place = inp.checked; libPlay(lib.clip); };
  const reset = el('button', { class: 't4-btn', type: 'button', onclick: () => { lib.opts = { ...LIB_DEF }; renderLibTools(); libPlay(lib.clip); } }, tr('lib_reset'));
  box.append(el('div', { class: 't4-opts' }, el('label', {}, mir, ` ${tr('lib_mirror')}`), el('label', {}, inp, ` ${tr('lib_inplace')}`), reset));
  if (lib.canEdit) {
    box.append(el('button', { class: 't4-btn primary wide', type: 'button', onclick: async (e) => {
      const btn = e.currentTarget; btn.disabled = true;
      const o = {};
      for (const [k, v] of Object.entries(lib.opts)) if (v !== LIB_DEF[k]) o[k] = v;
      const r = await api(`/api/mt/runs/${lib.run}/clips`, { method: 'POST', body: JSON.stringify({ add: [lib.clip.id], options: o }) });
      btn.disabled = false;
      toast(r.ok ? tr('lib_added') : ((r.body && r.body.detail && (r.body.detail.message_string || r.body.detail.error_string)) || tr('save_err')));
      if (r.ok) poll();
    } }, tr('lib_add')));
  } else if (lib.canEdit === false) box.append(el('p', { class: 't4-muted t4-hint' }, tr('lib_owner')));
}
function renderLib(body) {
  const search = el('input', { class: 't4-search', type: 'search', placeholder: tr('lib_search'), value: lib.q, autocomplete: 'off' });
  let st = 0;
  search.oninput = () => { lib.q = search.value.trim(); clearTimeout(st); st = setTimeout(libLoad, 180); };
  body.append(search, el('div', { class: 't4-tags', id: 't4-lib-tags' }), el('div', { class: 't4-liblist', id: 't4-lib-list' }), el('div', { class: 't4-libtools', id: 't4-lib-tools' }));
  renderLibList(); renderLibTools();
  if (!lib.doc || lib.run !== libRun()) libLoad();
  setTimeout(() => search.focus(), 30);
}
function showJob(view) {
  const box = $('t4-job');
  if (!box) return;
  box.hidden = false;
  const failed = view.state === 'failed';
  box.classList.toggle('failed', failed);
  const pct = Math.round(Math.max(0, Math.min(1, Number(view.progress || 0))) * 100);
  $('t4-job-fill').style.width = `${failed || view.state === 'ready' ? 100 : Math.max(3, pct)}%`;
  $('t4-job-text').textContent = failed ? tr('dl_failed') : view.state === 'ready' ? tr('dl_ready') : view.state === 'queued' ? tr('dl_queued') : `${tr('dl_running')} ${pct}%`;
}
function chooseTarget(target) {
  if (!manifest) return;
  const anim = $('t4-o-anim'), mix = $('t4-o-mixamo'), tex = $('t4-o-tex');
  const req = { target, clips: anim && !anim.checked ? [] : 'all', mesh: true, mixamo: !!(mix && mix.checked), textures: tex && !tex.checked ? 'separate' : 'embedded' };
  const locked = !(manifest.access && manifest.access.allowed);
  notifyIntent(target, locked);
  funnel('download_click', { props: { target, ...(locked ? { locked: true } : {}) } });
  if (locked) {
    pending = req;
    const pay = document.querySelector('.t4-pay');
    if (pay) { pay.classList.remove('pulse'); void pay.offsetWidth; pay.classList.add('pulse'); pay.scrollIntoView({ block: 'nearest', behavior: 'smooth' }); }
    return;
  }
  startExport(req);
}
async function startExport(req) {
  pending = null;
  if (job) clearTimeout(job.timer);
  job = { req, view: { state: 'queued', progress: 0.02 }, timer: 0 };
  showJob(job.view);
  const base = `/api/task/${encodeURIComponent(taskId)}`;
  let fmt = null;
  const mine = job;
  const step = async (first) => {
    if (job !== mine) return;
    const r = first ? await api(`${base}/downloads-v3-custom`, { method: 'POST', body: JSON.stringify(req) })
      : await api(`${base}/downloads-v3/${encodeURIComponent(fmt)}`);
    if (job !== mine) return;
    if (r.status === 401 || r.status === 402 || r.status === 403) { job = null; pending = req; await loadManifest(); renderDrawer(); return; }
    if (!r.ok || !r.body) {
      mine.errors = (mine.errors || 0) + 1;
      if (first || mine.errors > 5) { mine.view = { state: 'failed' }; showJob(mine.view); return; }
      mine.timer = setTimeout(() => step(false), 3000);
      return;
    }
    mine.errors = 0;
    fmt = r.body.format || fmt;
    mine.view = r.body;
    showJob(r.body);
    if (r.body.state === 'ready' && r.body.url) {
      const a = el('a', { href: r.body.url, download: '', hidden: true });
      document.body.appendChild(a); a.click(); setTimeout(() => a.remove(), 1000);
      return;
    }
    if (r.body.state === 'failed') return;
    mine.timer = setTimeout(() => step(false), 1500);
  };
  step(true);
}
$('t4-dl').onclick = () => (drawerOpen && drawerMode === 'dl' ? closeDrawer() : openDrawer('dl'));
$('t4-drawer-close').onclick = closeDrawer;
$('t4-private').onclick = () => togglePrivate();
$('t4-delete').onclick = () => (drawerOpen && drawerMode === 'own' && ownAction === 'delete' ? closeDrawer() : openOwn('delete'));

// ------------------------------------------------------------------ upload, share, account
const MODEL_EXT = ['glb', 'gltf', 'fbx', 'obj', 'zip'], IMAGE_EXT = ['png', 'jpg', 'jpeg', 'webp'];
let uploading = false;
async function upload(files) {
  if (uploading || !files.length) return;
  const ext = (f) => String(f.name || '').split('.').pop().toLowerCase();
  const model = files.find((f) => MODEL_EXT.includes(ext(f)));
  const image = files.find((f) => IMAGE_EXT.includes(ext(f)));
  if (!model && !image) { toast(tr('pick'), 4000); return; }
  uploading = true;
  toast(tr('uploading'), 0);
  funnel('upload_start', {});
  try {
    const body = new FormData();
    let url = '/api/generate/from-image';
    if (model) { body.append('source', 'upload'); body.append('file', model); body.append('type', 't_pose'); body.append('pipeline', 'v3'); url = '/api/task/create'; }
    else body.append('file', image);
    const resp = await fetch(url, { method: 'POST', body, credentials: 'same-origin' });
    const data = await resp.json().catch(() => ({}));
    if (resp.status === 401) { location.href = '/auth/login'; return; }
    if (resp.status === 402) { location.href = '/buy-credits'; return; }
    if (!resp.ok || !data.task_id) throw new Error((data && data.detail && (data.detail.message_string || (typeof data.detail === 'string' && data.detail))) || `HTTP ${resp.status}`);
    funnel('task_created', { task_id: data.task_id });
    location.href = taskHref(data.task_id);
  } catch (e) { toast(String((e && e.message) || e), 6000); funnel('task_create_failed', {}); } finally { uploading = false; }
}
$('t4-new').onclick = () => $('t4-file').click();
$('t4-file').onchange = () => { const f = Array.from($('t4-file').files || []); $('t4-file').value = ''; upload(f); };
const stage = $('t4-stage');
stage.addEventListener('dragover', (e) => { e.preventDefault(); stage.classList.add('drop'); });
stage.addEventListener('dragleave', () => stage.classList.remove('drop'));
stage.addEventListener('drop', (e) => { e.preventDefault(); stage.classList.remove('drop'); upload(Array.from((e.dataTransfer && e.dataTransfer.files) || [])); });
$('t4-share').onclick = async () => {
  const url = `${location.origin}/task?id=${encodeURIComponent(taskId)}`;
  try { await navigator.clipboard.writeText(url); toast(tr('copied')); } catch (e) { prompt('', url); }
};
// Owner 2026-11-29: «добавь в Share ссылку на телеграм веб апп … отдельной кнопкой рядом с кнопкой шаринга» and «кнопку
// в правом верхнем углу "AI Agent Skill & MCP Server" - которая копирует в буфер ссылку для аи агентов».
async function copyText(text, done) {
  try { await navigator.clipboard.writeText(text); toast(done); } catch (e) { prompt('', text); }
}
const TG_BOT = 'autorigbot';
if ($('t4-tg')) $('t4-tg').onclick = () => copyText(`https://t.me/${TG_BOT}?startapp=${encodeURIComponent(taskId)}`, tr('tg_copied'));
if ($('t4-agent')) $('t4-agent').onclick = () => {
  const o = location.origin, here = UUID.test(taskId);
  const text = [
    'AutoRig.online rigs and animates 3D models (humanoids, animals, creatures, cars). Instructions for an AI agent:',
    `- Guide (read this first): ${o}/llms.txt`,
    `- Agent skill with details: ${o}/skill.md`,
    `- MCP server (Streamable HTTP, no authentication): ${o}/mcp`,
    `- Upload a model without sign-in: curl -F "file=@model.glb" ${o}/api/agent/tasks`,
    '- Then poll the status_url from the answer until "state" is "ready"; downloads need the API key of my AutoRig account.',
    ...(here ? [`- The model I am looking at now: ${o}/task?id=${taskId} (status: ${o}/api/agent/tasks/${taskId})`] : []),
  ].join('\n');
  copyText(text, tr('agent_copied'));
};
api('/auth/me').then((r) => {
  const u = r.body && r.body.authenticated && r.body.user;
  const a = $('t4-user');
  if (u) {
    a.href = '/dashboard'; a.textContent = '';
    if (u.picture) a.append(el('img', { src: u.picture, alt: '', referrerpolicy: 'no-referrer' })); else a.textContent = String(u.name || u.email || '?').slice(0, 1).toUpperCase();
    a.classList.add('in'); a.title = `${u.name || tr('tip_user').split('\n')[0]}\n${tr('tip_user').split('\n')[1]}`;
  } else { a.href = `/auth/login?next=${encodeURIComponent(location.pathname + location.search)}`; a.textContent = tr('signin'); a.title = tr('tip_signin'); }
});

addEventListener('keydown', (e) => {
  const tag = (e.target && e.target.tagName || '').toLowerCase();
  if (tag === 'input' || tag === 'textarea' || e.metaKey || e.ctrlKey || e.altKey) return;
  if (e.key === ' ') { e.preventDefault(); viewer.skip(); viewer.togglePause(); }
  else if (e.key === '1') setMode('pbr'); else if (e.key === '3') setMode('weights');
  else if (e.key === 'b' || e.key === 'B') $('t4-bones').click();
  else if ((e.key === 't' || e.key === 'T') && $('t4-tpose')) $('t4-tpose').click();
  else if ((e.key === 'w' || e.key === 'W') && $('t4-wire')) $('t4-wire').click();
  else if (e.key === 'd' || e.key === 'D') $('t4-dl').click();
  else if (e.key === 'r' || e.key === 'R') viewer.resetView();
  else if (e.key === 'Escape') closeDrawer();
});

const labGlb = String(params.get('glb') || '');
if (/^\/static\/lab\/[\w.-]+\.glb$/.test(labGlb)) {      // a lab build for review: /task?glb=/static/lab/<name>.glb
  $('t4-name').textContent = labGlb.split('/').pop();
  viewer.load(labGlb, { rigged: true, intro: 'none' }).catch((e) => setStatus('fail', String(e.message || e), '', null));
} else if (!UUID.test(taskId)) setStatus('fail', tr('missing'), '', null);
else {
  if (UUID.test(taskId)) ldShow('open');
  poll();
  loadView();
  loadManifest().then(() => { if (params.get('dl') === '1') openDrawer('dl'); });
}
