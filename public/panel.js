'use strict';

const byId = id => document.getElementById(id);
const roles = { main: 'Principal', sub: 'Subagente', all: 'Geral' };
const states = { healthy: 'Saudável', unhealthy: 'Falhando', rate_limited: 'Cooldown', stale: 'Inativa', unknown: 'Não testada' };
const pending = new Set();
let revision = 0;

async function api(path, method = 'GET', payload) {
    const response = await fetch('/api/' + path, {
        method, cache: 'no-store',
        headers: payload ? { 'Content-Type': 'application/json' } : {},
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(20000)
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error?.message || data.error || 'Falha ao processar solicitação.');
    return data;
}

function element(tag, text, className = '') {
    const node = document.createElement(tag);
    node.textContent = text;
    node.className = className;
    return node;
}

function detail(text) {
    return element('div', text, 'detail');
}

function notify(message, error = false) {
    byId('notice').textContent = message;
    byId('notice').classList.toggle('error', error);
}

async function changeKey(key, remove) {
    if (pending.has(key.id)) return;
    if (remove && !confirm('Excluir a chave “' + key.name + '”?')) return;
    pending.add(key.id);
    refresh();
    try {
        const path = 'keys/' + encodeURIComponent(key.id);
        await api(remove ? path : path + '/check', remove ? 'DELETE' : 'POST');
        notify(remove ? 'Chave excluída.' : key.name + ' verificada com sucesso.');
    } catch (error) {
        notify(error.message, true);
    } finally {
        pending.delete(key.id);
        refresh();
    }
}

function row(key) {
    const { stats, health } = key;
    const item = document.createElement('article');
    const identity = document.createElement('div');
    identity.append(element('b', key.name), detail(roles[key.role] + ' · ' + key.maskedKey));
    const status = document.createElement('div');
    status.append(element('span', states[health.status], 'badge ' + health.status), detail(health.reason));
    const until = Math.max(Date.parse(health.cooldownUntil) || 0, Date.parse(health.circuitOpenUntil) || 0);
    if (until > Date.now()) status.append(detail('Bloqueio até ' + new Date(until).toLocaleString('pt-BR')));
    if (health.restrictedModels.length) status.append(detail('Restrição temporária em ' + health.restrictedModels.join(', ')));
    const usage = document.createElement('div');
    const rate = stats.successRate == null ? '—' : stats.successRate + '%';
    usage.append(element('b', stats.attempts + ' tentativas · ' + rate),
        detail(health.inFlight + ' em andamento · ' + stats.rateLimits + ' limites'),
        detail('Latência média ' + (stats.averageLatencyMs == null ? '—' : stats.averageLatencyMs + ' ms')),
        detail('Último sucesso ' + (health.authVerifiedAt ? new Date(health.authVerifiedAt).toLocaleString('pt-BR') : '—')));
    const actions = element('div', '', 'actions');
    for (const remove of [false, true]) {
        const button = element('button', remove ? 'Excluir' : 'Verificar', remove ? 'danger' : '');
        button.disabled = pending.has(key.id);
        button.onclick = () => changeKey(key, remove);
        actions.append(button);
    }
    item.append(identity, status, usage, actions);
    return item;
}

async function refresh() {
    const current = ++revision;
    try {
        const { keys, available, queued, queueLimit, port } = await api('status');
        if (current !== revision) return;
        const sum = fn => keys.reduce((total, key) => total + fn(key), 0);
        const successes = sum(key => key.stats.successes);
        const completed = successes + sum(key => key.stats.failures);
        byId('endpoint').textContent = 'Porta ' + port + ' · /v1';
        byId('available').textContent = available + ' / ' + keys.length;
        byId('active').textContent = sum(key => key.health.inFlight);
        byId('queued').textContent = queueLimit ? queued + ' / ' + queueLimit : 'Desativada';
        byId('rate').textContent = completed ? (100 * successes / completed).toLocaleString('pt-BR', { maximumFractionDigits: 1 }) + '%' : '—';
        const empty = element('div', 'Adicione uma chave NVIDIA para começar a encaminhar chamadas.', 'empty');
        byId('keys').replaceChildren(...(keys.length ? keys.map(row) : [empty]));
        byId('sync').className = '';
        byId('sync').textContent = 'Atualizado às ' + new Date().toLocaleTimeString('pt-BR');
    } catch {
        if (current !== revision) return;
        byId('sync').className = 'error';
        byId('sync').textContent = 'Falha na atualização. Os dados podem estar desatualizados.';
    }
}

byId('add').onclick = () => byId('newKey').showModal();
byId('settings').onclick = async () => {
    try {
        const config = await api('config');
        for (const input of byId('limits').elements) {
            if (!input.name) continue;
            if (input.type === 'checkbox') input.checked = config[input.name];
            else input.value = config[input.name];
        }
        byId('config').showModal();
    } catch (error) { notify(error.message, true); }
};

for (const form of document.forms) {
    const dialog = form.closest('dialog');
    const alert = form.querySelector('[role=alert]');
    const submit = form.querySelector('.primary');
    form.querySelector('button[type=button]').onclick = () => dialog.close();
    dialog.onclose = () => { form.reset(); alert.textContent = ''; };
    form.onsubmit = async event => {
        event.preventDefault();
        if (submit.disabled) return;
        const payload = {};
        for (const input of form.elements) {
            if (!input.name) continue;
            payload[input.name] = input.type === 'checkbox' ? input.checked :
                input.type === 'number' ? input.valueAsNumber : input.value.trim();
        }
        submit.disabled = true;
        const adding = form.id === 'keyForm';
        try {
            await api(adding ? 'keys' : 'config', 'POST', payload);
            dialog.close();
            notify(adding ? 'Chave adicionada.' : 'Configurações salvas.');
            refresh();
        } catch (error) { alert.textContent = error.message; }
        finally { submit.disabled = false; }
    };
}

byId('refresh').onclick = refresh;
setInterval(() => { if (!document.hidden) refresh(); }, 10000);
document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
refresh();
