import { Check, ChevronLeft, ChevronRight, Layers, Plus, RotateCcw, X, createElement } from 'lucide'
import { esc } from './ui.js'
import './variants.css'

const icons = { Check, ChevronLeft, ChevronRight, Layers, Plus, RotateCcw, X }
const icon = name => `<i data-variant-icon="${name}"></i>`
const button = (action, glyph, title, label = '') =>
  `<button type="button" data-variant-action="${action}" title="${esc(title)}" aria-label="${esc(title)}">${icon(glyph)}${esc(label)}</button>`
const text = value => typeof value === 'string' ? value.trim().slice(0, 96) : ''
const initialState = () => ({ version: 1, assignments: [], selection: [] })

function extras(node) {
  const data = node.userData
  const slot = text(data.realScene?.slot ?? data.realSceneSlot)
  const item = text(data.realScene?.variant ?? data.realSceneVariant)
  const active = data.realScene?.active ?? data.realSceneActive
  return slot && item ? { slot, item, active: typeof active === 'boolean' ? active : undefined } : null
}

// Names alone are hints. A user must accept each proposed slot before it
// affects visibility, even if the names follow an explicit DCC convention.
function suggestion(name) {
  const explicit = /^(?:rs|variant|slot)[_.:| -]+([^.:|_]+)[_.:| -]+(.+)$/i.exec(name)
    || /^(.+?)(?:__|[:|])(?:variant[_.:| -]+)?(.+)$/i.exec(name)
  const known = /^(hair(?:style)?|headgear|hat|helmet|armor|armour|weapon|shirt|jacket|coat|top|pants|trousers|skirt|outfit|shoes|boots|tail|horns?|wings?|saddle|mane|fur|beak|antenna|accessory)[_. -]+(.+)$/i.exec(name)
  const match = explicit || known
  if (!match) return null
  const slot = text(match[1])
  const item = text(match[2])
  if (!slot || !item || /^(?:left|right|l|r|lod\d*|mesh|geo|armature)$/i.test(item)) return null
  return { slot, item }
}

function modelNodes(root) {
  const entries = []
  const original = new Map()
  function visit(node, path, inherited, hint, parentsVisible) {
    const data = node.userData
    if (data.sceneAttachment || data.editorOnly || data.suraSlot || data.suraHair || data.suraAccessory) return
    const tagged = extras(node)
    const metadata = tagged || inherited
    const suggested = metadata ? null : suggestion(node.name) || hint
    const visible = parentsVisible && node.visible
    const entry = {
      path, node, name: text(node.name) || node.type, visible, metadata, suggested, leaves: []
    }
    if (node.isMesh || node.isPoints || node.isLine) entry.leaves.push(entry)
    node.children.forEach((child, index) => {
      const leaves = visit(child, path + '/' + index, metadata, suggested, visible)
      if (leaves) entry.leaves.push(...leaves)
    })
    if (entry.leaves.length && !node.isBone) {
      original.set(node, node.visible)
      if (node === root || node.name || entry.leaves[0] === entry) entries.push(entry)
    }
    return entry.leaves
  }
  visit(root, 'root', null, null, true)
  const leaves = entries.filter(entry => entry.leaves[0] === entry)
  const identifiers = new Map(leaves.map(entry => [entry.path, entry]))
  return { entries, leaves, original, identifiers }
}

function catalog(entries, property) {
  const groups = new Map()
  for (const entry of entries) {
    const spec = entry[property]
    if (!spec) continue
    if (!groups.has(spec.slot)) groups.set(spec.slot, new Map())
    const items = groups.get(spec.slot)
    if (!items.has(spec.item)) items.set(spec.item, [])
    items.get(spec.item).push(entry)
  }
  return groups
}

function defaults(items) {
  const active = [], implicit = []
  for (const [item, members] of items) {
    const declared = members.map(entry => entry.spec.active)
    if (declared.includes(true)) active.push(item)
    else if (!declared.includes(false) && members.some(entry => entry.visible)) implicit.push(item)
  }
  return active.length ? active : implicit.slice(0, 1)
}

function normalizedState(value) {
  if (!value || value.version !== 1) return initialState()
  return {
    version: 1,
    assignments: Array.isArray(value.assignments) ? value.assignments.filter(Boolean) : [],
    selection: Array.isArray(value.selection) ? value.selection.filter(Boolean) : []
  }
}

export function createVariants(root, obj) {
  const { entries, leaves, original, identifiers } = modelNodes(root)
  const assignable = entries.filter(entry => entry.node !== root || entry.leaves[0] === entry)
  const byPath = new Map(assignable.map(entry => [entry.path, entry]))
  const controlled = new Set()
  let owner = obj, state, groups, guesses, active, lookup
  let current = '', edit = false, pending = new Set(), filter = ''
  let container, callbacks = {}, events, disposed = false

  function restore() {
    for (const node of controlled) node.visible = original.get(node)
    controlled.clear()
  }

  function apply() {
    restore()
    for (const [slot, items] of groups) {
      for (const [item, members] of items) {
        const visible = active.get(slot).includes(item)
        for (const { node } of members) {
          node.visible = visible
          controlled.add(node)
          // Explicitly disabled groups may be hidden at their parent in GLB.
          // Reopen only the branch containing a selected, registered variant.
          if (!visible) continue
          for (let parent = node.parent; parent && parent !== root; parent = parent.parent) {
            if (parent.isBone || !original.has(parent) || parent.visible) continue
            if (parent.isMesh || !extras(parent)) continue
            parent.visible = true
            controlled.add(parent)
          }
        }
      }
    }
  }

  function sync(next = owner) {
    if (disposed) return
    if (next !== owner) {
      edit = false
      pending.clear()
      filter = ''
    }
    owner = next
    state = normalizedState(owner.variants)
    lookup = new Map()
    for (const entry of leaves) entry.spec = entry.metadata
    for (const assignment of state.assignments) {
      const entry = identifiers.get(assignment.path)
      if (!entry || assignment.name !== entry.name) continue
      const slot = text(assignment.slot), item = text(assignment.item)
      entry.spec = slot && item ? { slot, item } : null
    }
    groups = catalog(leaves, 'spec')
    guesses = catalog(leaves.filter(entry => !entry.spec), 'suggested')
    for (const [slot, items] of guesses) if (items.size < 2 || groups.has(slot)) guesses.delete(slot)
    active = new Map()
    for (const [slot, items] of groups) {
      const stored = state.selection.find(selection => selection.slot === slot)
      const selected = Array.isArray(stored?.items)
        ? [...new Set(stored.items.filter(item => items.has(item)))] : defaults(items)
      active.set(slot, selected)
      for (const [item, members] of items) {
        for (const { node } of members) lookup.set(node, { slot, item })
      }
    }
    if (!groups.has(current)) current = groups.keys().next().value || ''
    apply()
    draw()
  }

  function hit(mesh) {
    if (disposed) return null
    for (let node = mesh; node; node = node.parent) {
      if (node.userData.sceneAttachment || node.userData.editorOnly) return null
      if (lookup.has(node)) return { ...lookup.get(node) }
      if (node === root) break
    }
    return null
  }

  function meshes(slot, item) {
    return disposed ? [] : (groups.get(slot)?.get(item) || []).map(entry => entry.node)
  }

  function saveSelection(slot, selection) {
    const values = [...new Set(selection.filter(item => groups.get(slot)?.has(item)))]
    state.selection = state.selection.filter(value => value.slot !== slot)
    state.selection.push({ slot, items: values })
    active.set(slot, values)
    owner.variants = state
    current = slot
    apply()
    draw()
  }

  function select(slot, items) {
    if (disposed || !groups.has(slot)) return false
    saveSelection(slot, Array.isArray(items) ? items : [items])
    return true
  }

  function cycle(slot, item, dir = 1) {
    const variants = groups.get(slot)
    if (disposed || !variants?.size) return null
    const keys = [...variants.keys()]
    const selected = active.get(slot)
    const initial = keys.indexOf(item)
    const step = dir < 0 ? -1 : 1
    const start = initial < 0 ? (step > 0 ? -1 : 0) : initial
    const others = selected.filter(value => value !== item)
    let next = item
    for (let i = 1; i <= keys.length; i++) {
      const candidate = keys[(start + step * i + keys.length) % keys.length]
      if (!others.includes(candidate)) {
        next = candidate
        break
      }
    }
    if (next === item && selected.includes(item)) return item
    saveSelection(slot, [...others, next])
    return next
  }

  function assign(nodes, slotName, itemName) {
    if (disposed) return
    const slot = text(slotName), item = text(itemName)
    const changed = new Set()
    for (const node of nodes) {
      const entry = typeof node === 'string' ? byPath.get(node) : assignable.find(row => row.node === node)
      for (const leaf of entry?.leaves || []) changed.add(leaf)
    }
    if (!changed.size) return
    const paths = new Set([...changed].map(entry => entry.path))
    state.assignments = state.assignments.filter(entry => !paths.has(entry.path))
    for (const entry of changed) {
      if ((slot && item) || entry.metadata) state.assignments.push({ path: entry.path, name: entry.name, slot, item })
    }
    owner.variants = state
    edit = false
    sync()
    if (slot && item) saveSelection(slot, [...active.get(slot), item])
    return item
  }

  function accept(slot) {
    const suggestions = guesses.get(slot)
    if (disposed || !suggestions) return
    for (const [item, members] of suggestions) {
      for (const { path, name } of members) state.assignments.push({ path, name, slot, item })
    }
    owner.variants = state
    current = slot
    sync()
    return slot
  }

  function reset(slot) {
    if (disposed) return
    edit = false
    if (!slot) delete owner.variants
    else {
      state.selection = state.selection.filter(value => value.slot !== slot)
      owner.variants = state
    }
    sync()
  }

  function commit(operation) {
    callbacks.checkpoint?.()
    operation()
    callbacks.refresh?.()
  }

  function nodeList() {
    const query = filter.trim().toLocaleLowerCase()
    const matched = assignable.filter(entry => !query || entry.name.toLocaleLowerCase().includes(query))
    const nodes = matched.map(entry => {
      const detail = entry.leaves.length > 1 ? entry.leaves.length + ' meshes' : entry.spec?.slot || ''
      return `<label title="${esc(entry.name + ' · ' + entry.path)}">
        <input type="checkbox" data-variant-node="${entry.path}" ${pending.has(entry.path) ? 'checked' : ''}>
        <span class="ellipsis">${esc(entry.name)}</span><small>${esc(detail)}</small></label>`
    }).join('')
    return nodes || '<span class="rs-variant-empty">No matching nodes</span>'
  }

  function updateForm() {
    const form = container?.querySelector('.rs-variant-form')
    if (!form) return
    const slot = form.elements.namedItem('slot').value.trim()
    const item = form.elements.namedItem('item').value.trim()
    form.querySelector('button[type=submit]').disabled = !pending.size || !slot || !item
    form.querySelector('[data-variant-action="unassign"]').disabled = !pending.size
  }

  function draw() {
    if (disposed || !container) return
    if (!assignable.length) {
      container.replaceChildren()
      return
    }
    const choices = [...groups].map(([slot]) =>
      `<option value="${esc(slot)}" ${slot === current ? 'selected' : ''}>${esc(slot)}</option>`
    ).join('')
    const variantRows = [...(groups.get(current) || [])].map(([item, members]) => {
      const on = active.get(current).includes(item)
      return `<div class="rs-variant-row${on ? ' enabled' : ''}" data-variant-item="${esc(item)}">
        <button type="button" data-variant-action="toggle" aria-pressed="${on}" title="Layer ${esc(item)}">
          <span class="rs-variant-mark">${on ? icon('Check') : ''}</span>
          <span class="ellipsis">${esc(item)}</span>${members.length > 1 ? '<small>' + members.length + '</small>' : ''}
        </button>
        <button type="button" data-variant-action="solo" title="Show only ${esc(item)}" aria-label="Show only ${esc(item)}">Solo</button>
      </div>`
    }).join('')
    const prompts = [...guesses].map(([slot, items]) =>
      `<button type="button" data-variant-action="accept" data-guess="${esc(slot)}" class="rs-variant-proposal" title="${esc([...items.keys()].join(' · '))}">
        ${icon('Plus')}<span class="ellipsis">Use ${esc(slot)}</span><small>${items.size} options</small></button>`
    ).join('')
    const manual = `<form class="rs-variant-form">
      <input name="slot" placeholder="Slot, e.g. Wings" aria-label="Variant slot name" maxlength="96" value="${esc(current)}" required>
      <input name="item" placeholder="Variant name" aria-label="Variant name" maxlength="96" required>
      <input name="filter" type="search" placeholder="Filter nodes" aria-label="Filter model nodes" value="${esc(filter)}">
      <div class="rs-variant-nodes">${edit ? nodeList() : ''}</div>
      <div class="rs-variant-bar">
        <button type="button" data-variant-action="unassign" title="Return checked nodes to their original visibility">Unassign</button>
        <button class="rs-variant-apply" type="submit">Assign</button>
      </div>
    </form>`
    container.innerHTML = `<section class="section rs-variants">
      <div class="section-head">${icon('Layers')} Variants<span class="spacer"></span>
        ${owner.variants ? button('reset', 'RotateCcw', 'Restore all imported variant assignments and visibility') : ''}
        ${button('edit', edit ? 'X' : 'Plus', edit ? 'Cancel' : 'Assign model nodes to slots')}
      </div>
      ${choices ? `<div class="rs-variant-bar">
        <select data-variant-slot aria-label="Variant slot">${choices}</select>
        ${button('previous', 'ChevronLeft', 'Previous variant')}
        ${button('next', 'ChevronRight', 'Next variant')}
        ${button('restore', 'RotateCcw', 'Restore slot selection')}
      </div><div class="rs-variant-list">${variantRows}</div>` : ''}
      ${edit ? manual : prompts}
      ${!edit && !choices && !prompts ? button('edit', 'Plus', 'Assign model nodes to a slot', 'Assign nodes') : ''}
    </section>`
    for (const node of container.querySelectorAll('[data-variant-icon]')) {
      node.replaceWith(createElement(icons[node.dataset.variantIcon]))
    }
    updateForm()
  }

  function handleClick(event) {
    const button = event.target.closest('[data-variant-action]')
    if (!button) return
    const command = button.dataset.variantAction
    const item = button.closest('[data-variant-item]')?.dataset.variantItem
    const selection = active.get(current) || []
    if (command === 'edit') {
      edit = !edit
      filter = ''
      pending.clear()
      draw()
      container.querySelector('.rs-variant-form input')?.focus()
    } else if (command === 'reset') commit(() => reset())
    else if (command === 'restore') commit(() => reset(current))
    else if (command === 'unassign') commit(() => assign(pending, '', ''))
    else if (command === 'accept') commit(() => accept(button.dataset.guess))
    else if (command === 'previous' || command === 'next') {
      commit(() => cycle(current, selection.at(-1), command === 'next' ? 1 : -1))
    } else if (command === 'toggle') {
      commit(() => select(current, selection.includes(item) ? selection.filter(name => name !== item) : [...selection, item]))
    } else if (command === 'solo') commit(() => select(current, item))
  }

  function mount(element, hooks = {}) {
    events?.abort()
    callbacks = hooks
    container = element
    if (!container || disposed) return
    events = new AbortController()
    const options = { signal: events.signal }
    container.addEventListener('click', handleClick, options)
    container.addEventListener('change', event => {
      event.stopPropagation()
      const target = event.target
      if (target.hasAttribute('data-variant-slot')) {
        current = target.value
        edit = false
        draw()
      } else if (target.hasAttribute('data-variant-node')) {
        if (target.checked) pending.add(target.dataset.variantNode)
        else pending.delete(target.dataset.variantNode)
        updateForm()
      }
    }, options)
    container.addEventListener('input', event => {
      if (event.target.name === 'filter') {
        filter = event.target.value
        container.querySelector('.rs-variant-nodes').innerHTML = nodeList()
      }
      updateForm()
    }, options)
    container.addEventListener('submit', event => {
      event.preventDefault()
      const slot = event.target.elements.namedItem('slot').value.trim()
      const item = event.target.elements.namedItem('item').value.trim()
      if (pending.size && slot && item) {
        commit(() => assign(pending, slot, item))
      }
    }, options)
    draw()
  }

  function dispose() {
    disposed = true
    events?.abort()
    restore()
    container = null
    callbacks = {}
    lookup.clear()
  }

  sync()
  return {
    hit, meshes, cycle, sync, mount, dispose, assign, select, accept, reset,
    get slots() {
      return [...groups].map(([slot, items]) => ({
        slot, items: [...items.keys()], active: [...active.get(slot)]
      }))
    },
    get suggestions() { return [...guesses.keys()] }
  }
}
