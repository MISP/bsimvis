/**
 * EntityRenderer Module for BSimVis
 * Standardizes rendering of functions, hashes, tags, and clusters.
 */

/** Notes written by the agent, whichever name the API gave the author. */
function isAINoteOwner(owner) {
    return ['llm', 'ai'].includes(String(owner).toLowerCase());
}

window.EntityRenderer = {
    /**
     * Renders a function signature with interactions.
     * @param {Object} f - Function data
     * @param {Object} options - Rendering options (showActions, inline, etc.)
     * @returns {string} HTML string
     */
    /**
     * Call-graph degree cell (caller_count / callee_count).
     * Zero is dimmed rather than hidden, so "no callers" reads as a real
     * answer and not as missing data on un-backfilled collections.
     */
    renderCallCount: function(n) {
        const v = Number(n) || 0;
        return v
            ? `<span class="mono" style="color:var(--accent); font-weight:bold;">${v}</span>`
            : `<span class="mono dim">0</span>`;
    },

    renderFunction: function(f, options = {}) {
        const name = fnName(f) || 'Unknown';
        const namespace = f['namespace'] || '';
        const parameters = f['parameters'] || [];
        const returnType = f['return_type'] || 'void';
        const entry = f['entrypoint_address'] || '';
        const file_md5 = f['file_md5'] || '';
        const featCount = f['bsim_features_count'] || 0;
        
        let collection = stripPoolPrefix(f['collection'] || '') || (typeof getCollectionFromHash === 'function' ? getCollectionFromHash() : 'main');
        
        const funcId = f['function_id'] || `${collection}:func:${file_md5}:${entry}`;
        
        // Use global formatSigComponent from utils.js
        const fInfo = (typeof formatSigComponent === 'function') 
            ? formatSigComponent(namespace, returnType, name, parameters)
            : { ns: namespace, ret: returnType, params: parameters, fullSig: name };

        const showActions = options.showActions !== false;
        const hideNote = options.hideNote === true;
        
        let actionsHtml = '';
        if (showActions) {
            actionsHtml = `
                <div class="entity-actions" style="display:inline-flex; gap:4px; margin-left: auto; flex-shrink: 0; padding-left: 8px;">
                    ${hideNote ? '' : this.renderNoteButton(funcId, f.note_owners, { ...options, raw_data: f })}
                </div>
            `;
        }

        return `
            <div class="entity-function" style="display:flex; align-items:center; gap:8px; overflow:hidden; width: 100%;" 
                 title="${escapeAttr(fInfo.fullSig)}"
                 data-entity-data='${escapeAttr(JSON.stringify(f))}'
                 draggable="true" ondragstart="typeof onTableRowDragStart === 'function' && onTableRowDragStart(event)"
                 oncontextmenu='EntityRenderer.handleContextMenu(event, "function", this)'>
                <b class="entity-name" style="color:var(--accent); cursor:pointer; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; flex: 1; min-width: 0;" ${options.noNav ? '' : `
                   onmouseenter="typeof showCodePreview === 'function' && showCodePreview(${escapeAttr(jsString(funcId))}, ${escapeAttr(jsString(name))}, ${escapeAttr(jsString(entry))}, ${escapeAttr(jsString(file_md5))}, ${Number(featCount) || 0}, event)"
                   onmousemove="typeof moveCodePreview === 'function' && moveCodePreview(event)"
                   onmouseleave="typeof hideCodePreview === 'function' && hideCodePreview(event)"
                   ${options.noClick ? '' : `onclick="typeof showFunctionCodeById === 'function' && showFunctionCodeById(${escapeAttr(jsString(funcId))}, ${escapeAttr(jsString(name))}, '', event)"`}`}>
                    ${fInfo.ret ? `<span style="color:var(--token-address)">${escapeHtml(fInfo.ret)}</span> ` : ''}${fInfo.ns ? `<span style="opacity:0.8; color:var(--text)">${escapeHtml(fInfo.ns)}::</span>` : ''}${escapeHtml(name)}<span style="color:var(--text)">(</span>${fInfo.params.map(t => `<span style="color:var(--token-address)">${escapeHtml(t)}</span>`).join('<span style="color:var(--text)">, </span>')}<span style="color:var(--text)">)</span>
                </b>
                ${typeof nameBadge === 'function' ? nameBadge(f) : ''}
                ${actionsHtml}
            </div>
        `;
    },

    /**
     * Hover attributes that show the note preview tooltip. Reuses moveCodePreview for positioning.
     */
    notePreviewAttrs: function(id, mode) {
        return {
            onmouseenter: `typeof showNoteTooltip === 'function' && showNoteTooltip(${jsString(id)}, ${jsString(mode)}, event)`,
            onmousemove: `typeof moveCodePreview === 'function' && moveCodePreview(event)`,
            onmouseleave: `typeof hideNoteTooltip === 'function' && hideNoteTooltip()`
        };
    },

    /**
     * Extra class from note ownership: 'notes-ai' (purple pill), 'notes-both'
     * (yellow pill with a purple trailing edge), '' (yellow).
     */
    noteOwnerClass: function(noteOwners = []) {
        const hasAI = noteOwners.some(isAINoteOwner);
        const hasUser = noteOwners.some(o => !isAINoteOwner(o));
        if (hasAI && hasUser) return 'notes-both';
        if (hasAI) return 'notes-ai';
        return '';
    },

    /**
     * One dot per author class -- gold for a human, purple for the agent --
     * so a glance at the pill says who wrote what without opening the panel.
     */
    noteOwnerDots: function(noteOwners = []) {
        const dots = [];
        if (noteOwners.some(o => !isAINoteOwner(o))) dots.push('<i class="note-dot"></i>');
        if (noteOwners.some(isAINoteOwner)) dots.push('<i class="note-dot ai"></i>');
        return dots.length ? `<span class="note-dots">${dots.join('')}</span>` : '';
    },

    /**
     * The three note buttons differ only in which panel they open and what the
     * tooltip calls the entity; everything else is shared.
     */
    noteButtonModes: {
        func: { open: 'showNotePanel', has: 'Notes by', add: 'Add note' },
        file: { open: 'showFileNotePanel', has: 'File notes by', add: 'Add file note' },
        bin_sim: { open: 'showBinSimNotePanel', has: 'Pair notes by', add: 'Add pair note' },
        bin_cluster: { open: 'showBinClusterNotePanel', has: 'Cluster notes by', add: 'Add cluster note' }
    },

    renderNoteButtonFor: function(mode, id, noteOwners = [], options = {}) {
        const m = this.noteButtonModes[mode];
        const owners = noteOwners || [];
        const hasNotes = owners.length > 0;

        // An empty button in a table is noise: the column exists for the rows
        // that do carry a note.
        if (options.isTable === true && !hasNotes) return '';

        const noteCount = (options.raw_data || {}).note_count || owners.length || 0;
        const count = noteCount > 1 ? `<span class="note-count">${Number(noteCount)}</span>` : '';

        return UI.Button.render({
            className: `btn-note-action ${hasNotes ? 'has-notes ' + this.noteOwnerClass(owners) : ''}`,
            icon: hasNotes ? 'fa-solid fa-comment' : 'fa-regular fa-comment',
            tooltip: hasNotes ? `${m.has}: ${owners.join(', ')}` : m.add,
            onClick: `event.stopPropagation(); ${m.open}(${jsString(id)}, event)`,
            extraHtml: hasNotes ? this.noteOwnerDots(owners) + count : '',
            attr: hasNotes ? this.notePreviewAttrs(id, mode) : {}
        });
    },

    renderNoteButton: function(id, noteOwners = [], options = {}) {
        return this.renderNoteButtonFor('func', id, noteOwners, options);
    },

    renderFileNoteButton: function(id, noteOwners = [], options = {}) {
        return this.renderNoteButtonFor('file', id, noteOwners, options);
    },

    renderBinSimNoteButton: function(sid, noteOwners = [], options = {}) {
        return this.renderNoteButtonFor('bin_sim', sid, noteOwners, options);
    },

    /** `key` is the row's `cluster_key` ({coll}:bin_cluster:{algo}:{uuid}). */
    renderBinClusterNoteButton: function(key, noteOwners = [], options = {}) {
        return this.renderNoteButtonFor('bin_cluster', key, noteOwners, options);
    },

    /**
     * Handles context menu by parsing data attribute.
     */
    /**
     * The column the pointer was actually over: its header label and the text
     * in the cell.
     *
     * The menu is built entirely from the row object, which has no idea which
     * column was right-clicked -- so "Copy Name" on the File Name cell of a
     * function row copied the *function's* name, and there was no way at all to
     * copy a column the row object happens not to carry.
     */
    clickedCell: function(e) {
        const target = e && e.target;
        const el = (target && target.nodeType === 3) ? target.parentElement : target;
        if (!el || typeof el.closest !== 'function') return null;

        const td = el.closest('td');
        if (!td) return null;

        const table = td.closest('table');
        const headRow = table ? table.querySelector('thead tr') : null;
        const th = headRow ? headRow.children[td.cellIndex] : null;
        // data-label is set by the dashboard's header builder; fall back to the
        // header text with the sort arrow stripped off.
        const label = th
            ? (th.dataset.label || th.textContent.replace(/[↑↓↕]/g, '').trim())
            : '';

        let value = '';
        const valueEl = el.closest('[data-filter-value]');
        if (valueEl?.dataset?.filterValue) {
            value = valueEl.dataset.filterValue.trim();
        } else {
            const firstChild = td.querySelector('[data-filter-value]');
            if (firstChild?.dataset?.filterValue) {
                value = firstChild.dataset.filterValue.trim();
            } else {
                value = (td.dataset?.filterValue || td.textContent || '').trim();
            }
        }
        if (!value) return null;

        const headerTable = table && table.id === 'data-table'
            ? document.getElementById('header-table')
            : table;
        const filterCell = headerTable?.querySelector('thead .filter-row')?.cells[td.cellIndex];

        return { label: label || 'Cell', value: value, filterCell: filterCell || null };
    },

    handleContextMenu: function(e, type, el) {
        if (e) {
            e.preventDefault();
            e.stopPropagation();
        }
        
        // Prefer the top-most window that has the context menu module loaded
        let menuFn = null;
        let targetWindow = null;
        
        try {
            if (window.top && typeof window.top.showGraphContextMenu === 'function') {
                menuFn = window.top.showGraphContextMenu;
                targetWindow = window.top;
            } else if (window.parent && typeof window.parent.showGraphContextMenu === 'function') {
                menuFn = window.parent.showGraphContextMenu;
                targetWindow = window.parent;
            } else {
                menuFn = window.showGraphContextMenu;
                targetWindow = window;
            }
        } catch (err) {
            // Cross-origin or other error
            menuFn = window.showGraphContextMenu;
            targetWindow = window;
        }

        if (typeof menuFn === 'function') {
            try {
                const dataStr = el.getAttribute('data-entity-data');
                if (dataStr) {
                    const data = JSON.parse(dataStr);
                    const cell = EntityRenderer.clickedCell(e);
                    if (cell) data.__cell = cell;

                    if (targetWindow !== window) {
                        // Adjust coordinates for iframe
                        let rect = { left: 0, top: 0 };
                        try {
                            // Try to find this window's iframe element in the target window's document
                            const iframes = targetWindow.document.querySelectorAll('iframe');
                            for (let i = 0; i < iframes.length; i++) {
                                if (iframes[i].contentWindow === window) {
                                    rect = iframes[i].getBoundingClientRect();
                                    break;
                                }
                            }
                        } catch (err) {
                        }

                        const fakeEvent = {
                            clientX: e.clientX + rect.left,
                            clientY: e.clientY + rect.top,
                            preventDefault: () => { if (e.preventDefault) e.preventDefault(); },
                            stopPropagation: () => { if (e.stopPropagation) e.stopPropagation(); }
                        };
                        menuFn(fakeEvent, type, data);
                    } else {
                        menuFn(e, type, data);
                    }
                }
            } catch (err) {
                console.error("Failed to parse entity data for context menu", err);
            }
        }
    },

    /**
     * Renders an MD5 hash with interactions.
     */
    renderMd5: function(md5, options = {}) {
        if (!md5) return '<span class="mono dim">---</span>';
        const actualMd5 = md5.includes(':') ? md5.split(':').pop() : md5;
        const displayMd5 = options.full ? actualMd5 : actualMd5.substring(0, 8);
        // A caller that knows the row's own collection should say so; guessing it
        // from the URL mislabels rows that came from another collection.
        // stripPoolPrefix unwraps a pooled collection id the same way
        // renderFunction does, so the file id names the owning collection.
        const collection = stripPoolPrefix(options.collection || '')
            || stripPoolPrefix(typeof getCollectionFromHash === 'function' ? getCollectionFromHash() : 'main')
            || 'main';
        const fileId = `${collection}:file:${actualMd5}`;
        const fileData = { md5: actualMd5, fileId: fileId, name: actualMd5 };
        // ponytail: enable direct file context menu from any rendered md5
        return `
            <span class="entity-md5 mono" style="color:var(--accent); cursor:pointer;" title="${escapeAttr(actualMd5)}"
                  data-entity-data='${escapeAttr(JSON.stringify(fileData))}'
                  onclick="event.stopPropagation(); openFileDetails(${escapeAttr(jsString(collection))}, ${escapeAttr(jsString(actualMd5))}, ${escapeAttr(jsString(actualMd5))}, event)"
                  oncontextmenu='event.stopPropagation(); typeof EntityRenderer !== "undefined" && EntityRenderer.handleContextMenu(event, "file", this)'># ${escapeHtml(displayMd5)}</span>
        `;
    },

    /**
     * Renders a tag editor/viewer.
     */
    renderTag: function(etype, eid, tags, user_tags, options = {}) {
        if (typeof renderTagEditor === 'function') {
            return renderTagEditor(etype, eid, tags, user_tags, options);
        }
        return '';
    },

    /**
     * Renders cluster cards.
     */
    renderClusterCard: function(clusters, isBinary = false, visibleAxes = null, options = {}) {
        if (typeof renderClusterCards === 'function') {
            return renderClusterCards(clusters, isBinary, visibleAxes, options);
        }
        return '';
    },

    /**
     * Renders a file name with interactions (click to view details, right click for context menu).
     */
    renderFileName: function(filename, md5, collection = '', options = {}) {
        if (!filename && !md5) return '<span class="dim">Unknown</span>';
        const display = filename || md5 || 'Unknown';
        const actualMd5 = md5 ? (md5.includes(':') ? md5.split(':').pop() : md5) : '';
        const col = collection || (typeof getCollectionFromHash === 'function' ? getCollectionFromHash() : 'main');
        const fileId = `${col}:file:${actualMd5}`;
        const fileData = { md5: actualMd5, fileId: fileId, name: display, file_name: display };
        // ponytail: generic component for filename with both click and contextmenu support
        return `
            <span class="ui-file">${options.folder === false || !actualMd5 ? '' : FilePaths.html(col, actualMd5)}<b class="entity-filename" style="color:var(--accent); overflow:hidden; text-overflow:ellipsis; white-space:nowrap; cursor:pointer;"
               data-entity-data='${escapeAttr(JSON.stringify(fileData))}'
               onclick="openFileDetails(${escapeAttr(jsString(col))}, ${escapeAttr(jsString(actualMd5))}, ${escapeAttr(jsString(display))}, event)"
               oncontextmenu='event.stopPropagation(); typeof EntityRenderer !== "undefined" && EntityRenderer.handleContextMenu(event, "file", this)'>${escapeHtml(display)}</b></span>
        `;
    }
};

/**
 * Where a file sat in its archive. renderFileName leaves an empty slot; the lookups of one paint
 * go out together and are cached, so no list payload has to carry the path.
 */
window.FilePaths = {
    _known: new Map(),   // "coll:md5" -> [{ archive_md5, archive, path }]
    _asked: new Map(),   // "coll:md5" -> promise
    _timer: null,

    key(col, md5) { return `${typeof stripPoolPrefix === 'function' ? stripPoolPrefix(col) : col}:${md5}`; },
    folder(path) { return path.split('/').slice(0, -1).join('/'); },

    /** Locations of the files [[collection, md5]], as a map keyed like key(). */
    async load(files) {
        const byCol = new Map();
        files.forEach(([col, md5]) => {
            const k = this.key(col, md5);
            if (this._known.has(k) || this._asked.has(k)) return;
            const c = k.slice(0, k.lastIndexOf(':'));
            if (!byCol.has(c)) byCol.set(c, new Set());
            byCol.get(c).add(md5);
        });
        byCol.forEach((set, col) => {
            const md5s = [...set];
            for (let i = 0; i < md5s.length; i += 100) {
                const part = md5s.slice(i, i + 100); // keeps the URL short
                const job = fetch(`/api/file/locations?collection=${encodeURIComponent(col)}&md5s=${part.map(encodeURIComponent).join(',')}`)
                    .then(r => r.ok ? r.json() : Promise.reject(new Error(r.statusText)))
                    .then(d => part.forEach(m => this._known.set(`${col}:${m}`, (d.locations || {})[m] || [])))
                    .catch(e => console.warn('File paths not loaded:', e))
                    .finally(() => part.forEach(m => this._asked.delete(`${col}:${m}`)));
                part.forEach(m => this._asked.set(`${col}:${m}`, job));
            }
        });
        await Promise.all(files.map(([col, md5]) => this._asked.get(this.key(col, md5))));
        return this._known;
    },

    html(col, md5) {
        const k = this.key(col, md5);
        if (this._known.has(k)) return this._slot(k, this._inner(k));
        clearTimeout(this._timer);
        this._timer = setTimeout(() => this.fill(), 30);
        return this._slot(k, '', true);
    },
    _slot(k, inner, wait) { return `<span class="ui-path"${wait ? ' data-wait' : ''} data-file="${escapeAttr(k)}">${inner}</span>`; },

    tip(rows) { return rows.map(x => `${x.archive} › ${x.path}`).join('\n'); },

    _inner(k) {
        const rows = this._known.get(k) || [];
        const dirs = [...new Set(rows.map(x => this.folder(x.path)))].filter(Boolean);
        if (!dirs.length) return '';
        const col = k.slice(0, k.lastIndexOf(':'));
        return `<a href="${escapeAttr(this.url(col, dirs[0]))}" title="${escapeAttr(this.tip(rows))}" onclick="Nav.openPath(this.getAttribute('href'), event)">${escapeHtml(dirs[0].split('/').pop())}/</a>${dirs.length > 1 ? `<span title="${escapeAttr(this.tip(rows))}">+${dirs.length - 1}</span>` : ''}`;
    },

    /** The Files list of one folder; a `*` in its name is quoted so it is not a wildcard. */
    url(col, dir) {
        return `/collections/${encodeURIComponent(col)}/files?dir=${encodeURIComponent(dir.includes('*') ? quoteFilterValue(dir) : dir)}`;
    },

    async fill() {
        const slots = [...document.querySelectorAll('.ui-path[data-wait]')];
        await this.load(slots.map(el => {
            const k = el.dataset.file, i = k.lastIndexOf(':');
            return [k.slice(0, i), k.slice(i + 1)];
        }));
        slots.forEach(el => {
            const k = el.dataset.file, rows = this._known.get(k);
            if (!rows) return;
            el.removeAttribute('data-wait');
            el.innerHTML = this._inner(k);
            const name = el.nextElementSibling;
            if (rows.length && name && !name.title) name.title = this.tip(rows);
        });
    },
};
