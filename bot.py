"""Bot de editais, setagem e alistamento (polícia, UPA e facções) – discord.py 2.4+

Visitante -> registra-se (Civil) -> candidata-se a um edital -> avaliador aceita/recusa
-> candidato confirma presença ou justifica falta (até 24h antes) -> avaliador aprova/reprova.
Os dados ficam num canal privado do próprio Discord (#bot-dados). Sem banco de dados.
"""
import asyncio
import io
import json
import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import aiohttp
import discord
from aiohttp import web
from discord import app_commands
from discord.ext import tasks
from dotenv import load_dotenv

load_dotenv()
TOKEN = os.getenv("DISCORD_TOKEN")
if not TOKEN:
    raise SystemExit("Defina a variável DISCORD_TOKEN.")

# ───────────── CONFIGURAÇÕES AJUSTÁVEIS ─────────────
TZ = ZoneInfo("America/Sao_Paulo")
BLOQUEIO_DIAS = 7               # dias sem se candidatar após reprovação/recusa/falta de resposta (0 = desliga)
PRAZO_RESPOSTA_H = 24           # candidato responde até X horas antes da data marcada
REMOVER_CIVIL_AO_PASSAR = False
BLOQUEAR_ACIMA_DAS_VAGAS = True  # não deixa aprovar mais gente do que o número de vagas

CORPS = {
    "pm": ("Polícia Militar", "🚓"),
    "pc": ("Polícia Civil", "🚨"),
    "prf": ("Polícia Rodoviária Federal", "🛣️"),
    "gcm": ("GC Metropolitana", "🛡️"),
    "pf": ("Polícia Federal", "🚨"),
    "cavpm": ("Comando de Aviação da PM (CAVPM)", "🚁"),
    "baep": ("BAEP", "🚔"),
    "rota": ("ROTA", "💀"),
    "tor": ("TOR", "🚓"),
    "eb": ("Exército Brasileiro", "🪖"),
    "upa": ("UPA", "🏥"),
}

FIELDS = {
    "cargo_visitante": ("role", "Cargo Visitante"),
    "cargo_civil": ("role", "Cargo Civil (após registrar)"),
    "cargo_cidadao": ("role", "Cargo Cidadão (ao reprovar / perder a vaga)"),
    "canal_registro": ("channel", "Canal do painel de registro"),
    "canal_logs": ("channel", "Canal de logs das setagens"),
    "cargo_maximo": ("role", "Cargo máximo / líder (usa /painel, /limpar e /setagem)"),
    "cargo_avaliador": ("role", "Cargo Avaliador"),
    "cargo_candidato": ("role", "Cargo Candidato"),
    "cargo_aprovado": ("role", "Cargo de aprovado (entra na corporação)"),
    "canal_edital": ("channel", "Canal onde o edital é publicado"),
    "canal_candidaturas": ("channel", "Canal de candidaturas (avaliadores)"),
    "canal_resultados": ("channel", "Canal de resultados"),
}
GERAL_F = ["cargo_visitante", "cargo_civil", "cargo_cidadao", "canal_registro", "canal_logs"]
FACCAO_F = ["cargo_maximo"]
CORP_F = ["cargo_maximo", "cargo_avaliador", "cargo_candidato", "cargo_aprovado",
          "canal_edital", "canal_candidaturas", "canal_resultados"]

STATUS = {
    "pendente": ("⏳ Aguardando avaliação", 0xF1C40F),
    "aceito": ("📩 Aceito – aguardando resposta", 0x3498DB),
    "confirmado": ("✅ Presença confirmada", 0x2ECC71),
    "aprovado": ("🎖️ Aprovado", 0x2ECC71),
    "reprovado": ("❌ Reprovado", 0xE74C3C),
    "recusado": ("🚫 Candidatura recusada", 0xE74C3C),
    "justificado": ("📝 Falta justificada", 0x95A5A6),
    "expirado": ("⌛ Não respondeu no prazo", 0xE74C3C),
}
ICON = {"pendente": "⏳", "aceito": "⏳", "confirmado": "✅", "aprovado": "🎖️", "reprovado": "❌",
        "recusado": "🚫", "justificado": "📝", "expirado": "⌛"}
ACTIVE = ("pendente", "aceito", "confirmado")


def nm(c):
    return CORPS[c][0]


# ───────────── ARMAZENAMENTO (cada servidor guarda os próprios dados nele mesmo) ─────────────
# Em cada servidor o bot mantém um arquivo JSON num canal privado (#bot-dados).
STORE_CHANNEL_NAME = "bot-dados"
STATE = {"config": {}, "users": {}, "editais": {}, "apps": {}, "counters": {}, "orgs": {}, "cargos": {}, "seq": {}}
PREFIXED = ("config", "users", "counters", "orgs", "cargos")   # chaves no formato "guild_id:..."
state_ready = asyncio.Event()
STORES = {}      # guild_id -> {"ch": canal, "msg": id da mensagem, "ok": bool}
_dirty = set()   # servidores com mudanças a salvar


def save(gid):
    _dirty.add(gid)


def slice_of(gid):
    p = f"{gid}:"
    d = {k: {kk: vv for kk, vv in STATE[k].items() if kk.startswith(p)} for k in PREFIXED}
    d["editais"] = {k: v for k, v in STATE["editais"].items() if v["guild_id"] == gid}
    d["apps"] = {k: v for k, v in STATE["apps"].items() if v["guild_id"] == gid}
    d["seq"] = dict(STATE["seq"])
    return d


def merge_slice(d):
    for k in (*PREFIXED, "editais", "apps"):
        STATE[k].update(d.get(k, {}))
    for k, v in d.get("seq", {}).items():
        STATE["seq"][k] = max(STATE["seq"].get(k, 0), v)


def next_seq(name):
    STATE["seq"][name] = STATE["seq"].get(name, 0) + 1
    return STATE["seq"][name]


def cfg(gid, key):
    v = STATE["config"].get(f"{gid}:{key}")
    return int(v) if v else None


def set_cfg(gid, key, val):
    STATE["config"][f"{gid}:{key}"] = int(val)
    save(gid)


def get_app(aid):
    return STATE["apps"].get(str(aid))


def set_app(aid, **kw):
    a = STATE["apps"][str(aid)]
    a.update(kw)
    save(a["guild_id"])


def new_app(**kw):
    aid = next_seq("apps")
    STATE["apps"][str(aid)] = {"id": aid, **kw}
    save(kw["guild_id"])
    return aid


def active_app(gid, uid):
    for a in STATE["apps"].values():
        if a["guild_id"] == gid and a["user_id"] == uid and a["status"] in ACTIVE:
            return a
    return None


def apps_of_edital(eid):
    return sorted((a for a in STATE["apps"].values() if a.get("edital_id") == eid), key=lambda a: a["id"])


def get_user(gid, uid):
    return STATE["users"].get(f"{gid}:{uid}")


def upsert_user(gid, uid, **kw):
    STATE["users"].setdefault(f"{gid}:{uid}", {"nome": None, "game_id": None, "blocked_until": 0}).update(kw)
    save(gid)


def blocked_until(gid, uid):
    u = get_user(gid, uid)
    return u["blocked_until"] if u else 0


def block(gid, uid):
    if BLOQUEIO_DIAS <= 0:
        return 0
    until = int(time.time()) + BLOQUEIO_DIAS * 86400
    upsert_user(gid, uid, blocked_until=until)
    return until


def get_edital(eid):
    return STATE["editais"].get(str(eid))


def set_edital(eid, **kw):
    e = STATE["editais"][str(eid)]
    e.update(kw)
    save(e["guild_id"])


def new_edital(gid, corp, vagas, ano):
    ck = f"{gid}:{corp}:{ano}"
    STATE["counters"][ck] = STATE["counters"].get(ck, 0) + 1
    eid = next_seq("editais")
    STATE["editais"][str(eid)] = {"id": eid, "guild_id": gid, "corp": corp, "numero": STATE["counters"][ck],
                                  "ano": ano, "vagas": vagas, "status": "aberto", "panel_ch": None,
                                  "panel_msg_id": None, "res_msg_id": None, "created_ts": int(time.time())}
    save(gid)
    return eid


def drop_edital(eid):
    e = STATE["editais"].pop(str(eid), None)
    if e:
        ck = f"{e['guild_id']}:{e['corp']}:{e['ano']}"
        STATE["counters"][ck] = max(0, STATE["counters"].get(ck, 1) - 1)
        save(e["guild_id"])


def reset_counter(gid, corp, ano):
    STATE["counters"][f"{gid}:{corp}:{ano}"] = 0
    save(gid)


def ed_title(e):
    return f"Edital {e['numero']:03d}-{e['ano']}"


# ── organizações (corporações, UPA e facções) de cada servidor
def guild_orgs(gid):
    d = {k: (n, em, "upa" if k == "upa" else "policial") for k, (n, em) in CORPS.items()}
    p = f"{gid}:"
    for k, o in STATE["orgs"].items():
        if k.startswith(p):
            d[k[len(p):]] = (o["nome"], "🏴", "faccao")
    return d


def org_info(gid, key):
    return guild_orgs(gid).get(key)


def org_active(gid, key):
    """Facções sempre aparecem; corporações só depois de terem alguma configuração."""
    if key not in CORPS:
        return True
    p = f"{gid}:{key}:"
    return any(k.startswith(p) for k in STATE["config"]) or f"{gid}:{key}" in STATE["cargos"]


def make_nick(tipo, sigla, nome, pid):
    """Facção: 'nome | id'. Corporação/UPA: '[ SIGLA | nome | id ]'. Máximo de 32 caracteres."""
    if tipo == "faccao":
        def base(n):
            return f"{n} | {pid}"
    else:
        def base(n):
            return f"[ {sigla or '?'} | {n} | {pid} ]"
    nick = base(nome)
    if len(nick) > 32:
        nick = base(nome[:max(1, len(nome) - (len(nick) - 32))])
    return nick[:32]


async def load_guild(g):
    """Acha (ou cria) o canal privado de dados do servidor e carrega o JSON salvo."""
    ch = discord.utils.get(g.text_channels, name=STORE_CHANNEL_NAME)
    if not ch:
        try:
            ch = await g.create_text_channel(
                STORE_CHANNEL_NAME, topic="Dados do bot. NÃO apague este canal.",
                overwrites={g.default_role: discord.PermissionOverwrite(view_channel=False),
                            g.me: discord.PermissionOverwrite(view_channel=True, send_messages=True,
                                                              attach_files=True, read_message_history=True)})
        except discord.HTTPException:
            print(f"⚠️ [{g.name}] Sem permissão para criar #{STORE_CHANNEL_NAME}: os dados não serão salvos.")
            return
    st = {"ch": ch, "msg": None, "ok": False}
    STORES[g.id] = st
    try:
        async for m in ch.history(limit=50):
            if m.author.id == client.user.id and m.attachments and m.attachments[0].filename == "dados.json":
                st["msg"] = m.id
                merge_slice(json.loads(await m.attachments[0].read()))
                break
        st["ok"] = True
        print(f"[{g.name}] dados carregados.")
    except (discord.HTTPException, ValueError) as ex:
        print(f"⚠️ [{g.name}] Erro ao ler dados (não vou sobrescrever):", ex)


async def flush():
    for gid in list(_dirty):
        _dirty.discard(gid)
        st = STORES.get(gid)
        if not st or not st["ok"]:
            continue
        data = json.dumps(slice_of(gid), ensure_ascii=False).encode("utf-8")
        try:
            if st["msg"]:
                try:
                    await st["ch"].get_partial_message(st["msg"]).edit(
                        attachments=[discord.File(io.BytesIO(data), filename="dados.json")])
                    continue
                except discord.NotFound:
                    pass
            msg = await st["ch"].send(content="💾 Dados do bot (não apague esta mensagem)",
                                      file=discord.File(io.BytesIO(data), filename="dados.json"))
            st["msg"] = msg.id
        except discord.HTTPException as ex:
            _dirty.add(gid)
            print("Erro ao salvar dados:", ex)


@tasks.loop(seconds=5)
async def saver():
    await flush()


@saver.before_loop
async def _wait_saver():
    await state_ready.wait()


# ───────────── BOT / HELPERS ─────────────
class Bot(discord.Client):
    def __init__(self):
        super().__init__(intents=discord.Intents.default())
        self.tree = app_commands.CommandTree(self)

    async def setup_hook(self):
        self.add_dynamic_items(RegistrarBtn, EdBtn, AppBtn, ResSelect)
        await self.tree.sync()
        await start_web()
        saver.start()
        watcher.start()
        keep_alive.start()

    async def on_ready(self):
        print(f"Online como {self.user}")
        if not state_ready.is_set() and not getattr(self, "_loading", False):
            self._loading = True
            for g in self.guilds:
                await load_guild(g)
            state_ready.set()

    async def on_guild_join(self, g):
        await load_guild(g)

    async def close(self):
        await flush()
        await super().close()


client = Bot()


def role_of(g, key):
    rid = cfg(g.id, key)
    return g.get_role(rid) if rid else None


def chan_of(g, key):
    cid = cfg(g.id, key)
    return g.get_channel(cid) if cid else None


def has_role(member, key):
    r = role_of(member.guild, key)
    return bool(r and r in member.roles)


def is_owner(member):
    return member.id == member.guild.owner_id


def can_manage(member, corp):
    return is_owner(member) or has_role(member, f"{corp}:cargo_maximo")


def can_evaluate(member, corp):
    return can_manage(member, corp) or has_role(member, f"{corp}:cargo_avaliador")


def any_gestor(member):
    return any(has_role(member, f"{c}:cargo_maximo") for c in CORPS)


async def member_of(g, uid):
    m = g.get_member(uid)
    if m:
        return m
    try:
        return await g.fetch_member(uid)
    except discord.HTTPException:
        return None


async def change_roles(g, uid, add=(), remove=()):
    m = await member_of(g, uid)
    if not m:
        return
    add = [r for r in add if r]
    remove = [r for r in remove if r]
    try:
        if add:
            await m.add_roles(*add, reason="Sistema de editais")
        if remove:
            await m.remove_roles(*remove, reason="Sistema de editais")
    except discord.Forbidden:
        print("Sem permissão para alterar cargos (o cargo do bot precisa estar acima).")


async def volta_cidadao(g, uid, corp):
    await change_roles(g, uid, add=[role_of(g, "cargo_cidadao")], remove=[role_of(g, f"{corp}:cargo_candidato")])


async def send_dm(uid, embed, view=None):
    try:
        user = await client.fetch_user(uid)
        await user.send(embed=embed, view=view)
        return True
    except (discord.Forbidden, discord.HTTPException):
        return False


def parse_ts(dia, hora):
    try:
        dt = datetime.strptime(f"{dia.strip()} {hora.strip()}", "%d/%m/%Y %H:%M").replace(tzinfo=TZ)
        return int(dt.timestamp())
    except ValueError:
        return None


# ───────────── EMBEDS ─────────────
def app_embed(app, extra=None):
    txt, color = STATUS[app["status"]]
    ed = get_edital(app["edital_id"])
    e = discord.Embed(title=f"📥 Candidatura — {ed_title(ed)} · {nm(app['corp'])}", color=color)
    e.add_field(name="Candidato", value=f"<@{app['user_id']}>")
    e.add_field(name="Nome", value=app["nome"])
    e.add_field(name="ID", value=app["game_id"])
    e.add_field(name="Disponibilidade", value=app["disp"][:1000], inline=False)
    e.add_field(name="Status", value=txt, inline=False)
    if app.get("event_ts"):
        e.add_field(name="Data / Local", value=f"<t:{app['event_ts']}:F>\n📍 {app['local']}", inline=False)
    if extra:
        e.add_field(name="Observação", value=extra[:1000], inline=False)
    return e


def panel_embed(ed):
    aberto = ed["status"] == "aberto"
    e = discord.Embed(title=f"📢 {ed_title(ed)} — {nm(ed['corp'])}", color=0x2ECC71 if aberto else 0x95A5A6,
                      description="Clique em **Candidatar-se** e informe seu nome, ID e disponibilidade.\n\n"
                                  "• Apenas civis registrados podem se candidatar.\n"
                                  f"• Se for aceito, responda à convocação até {PRAZO_RESPOSTA_H}h antes da data marcada.")
    e.add_field(name="Vagas", value=str(ed["vagas"]))
    e.add_field(name="Inscritos", value=str(len(apps_of_edital(ed["id"]))))
    e.add_field(name="Situação", value="🟢 Inscrições abertas" if aberto else "🔒 Encerrado")
    return e


def res_embed(ed, apps):
    aprov = sum(1 for a in apps if a["status"] == "aprovado")
    lines = []
    for a in apps:
        when = f" — 📅 <t:{a['event_ts']}:f>" if a.get("event_ts") else ""
        lines.append(f"{ICON[a['status']]} <@{a['user_id']}> — {a['nome']} | {a['game_id']}{when}")
    e = discord.Embed(title=f"📋 Resultado — {ed_title(ed)} · {nm(ed['corp'])}", color=0x3498DB,
                      description=f"**Vagas:** {ed['vagas']} · **Aprovados:** {aprov}/{ed['vagas']}\n\n"
                                  + ("\n".join(lines) if lines else "_Nenhum candidato aceito ainda._"))
    e.set_footer(text="⏳ aguardando resposta • ✅ confirmou presença • 🎖️ aprovado • ❌ reprovado • "
                      "📝 justificou • ⌛ não respondeu")
    e.description = e.description[:4000]
    return e


def ed_view(ed):
    v = discord.ui.View(timeout=None)
    v.add_item(EdBtn("apply", ed["id"], disabled=ed["status"] != "aberto"))
    if ed["status"] == "aberto":
        v.add_item(EdBtn("close", ed["id"]))
    return v


async def refresh_painel(g, ed):
    ch = g.get_channel(ed["panel_ch"]) if ed.get("panel_ch") else None
    if ch and ed.get("panel_msg_id"):
        try:
            await ch.get_partial_message(ed["panel_msg_id"]).edit(embed=panel_embed(ed), view=ed_view(ed))
        except discord.HTTPException:
            pass


async def refresh_resultado(g, eid):
    """Cria/atualiza o embed único do edital no canal de resultados da corporação."""
    ed = get_edital(eid)
    ch = chan_of(g, f"{ed['corp']}:canal_resultados")
    if not ch:
        return
    apps = [a for a in apps_of_edital(eid) if a["status"] not in ("pendente", "recusado")]
    pend = [a for a in apps if a["status"] == "confirmado"][:25]
    view = None
    if pend:
        view = discord.ui.View(timeout=None)
        view.add_item(ResSelect(eid, [
            discord.SelectOption(label=f"{a['nome']} | {a['game_id']}"[:100], value=str(a["id"]),
                                 description=f"📅 {datetime.fromtimestamp(a['event_ts'], TZ):%d/%m %H:%M}")
            for a in pend]))
    embed = res_embed(ed, apps)
    try:
        if ed["res_msg_id"]:
            await ch.get_partial_message(ed["res_msg_id"]).edit(embed=embed, view=view)
            return
    except discord.NotFound:
        pass
    try:
        msg = await ch.send(embed=embed, view=view)
        set_edital(eid, res_msg_id=msg.id)
    except discord.Forbidden:
        pass


async def edit_cards(g, aid, extra=None):
    """Atualiza o card da candidatura e remove os botões."""
    app = get_app(aid)
    ch = chan_of(g, f"{app['corp']}:canal_candidaturas")
    if ch and app.get("cand_msg_id"):
        try:
            await ch.get_partial_message(app["cand_msg_id"]).edit(embed=app_embed(app, extra=extra), view=None)
        except discord.HTTPException:
            pass


# ───────────── AÇÕES FINAIS ─────────────
async def do_reprovar(g, app, motivo, by, final):
    set_app(app["id"], status="reprovado" if final else "recusado")
    until = block(g.id, app["user_id"])
    if final:
        await volta_cidadao(g, app["user_id"], app["corp"])
    ed = get_edital(app["edital_id"])
    txt = f"**Motivo:** {motivo}"
    if until:
        txt += f"\n\nVocê não poderá se candidatar novamente até <t:{until}:F>."
    titulo = "❌ Reprovado" if final else "🚫 Candidatura recusada"
    await send_dm(app["user_id"], discord.Embed(title=f"{titulo} — {ed_title(ed)} · {nm(app['corp'])}",
                                                color=0xE74C3C, description=txt))
    await edit_cards(g, app["id"], extra=f"{titulo.split(' ', 1)[1]} por {by.mention}: {motivo}")
    await refresh_resultado(g, app["edital_id"])


async def do_aprovar(g, app, by):
    set_app(app["id"], status="aprovado")
    corp = app["corp"]
    remove = [role_of(g, f"{corp}:cargo_candidato")]
    if REMOVER_CIVIL_AO_PASSAR:
        remove.append(role_of(g, "cargo_civil"))
    await change_roles(g, app["user_id"], add=[role_of(g, f"{corp}:cargo_aprovado")], remove=remove)
    ed = get_edital(app["edital_id"])
    await send_dm(app["user_id"], discord.Embed(
        title=f"🎖️ Aprovado — {ed_title(ed)} · {nm(corp)}", color=0x2ECC71,
        description="Parabéns! Você foi aprovado e já recebeu seu cargo."))
    await edit_cards(g, app["id"], extra=f"Aprovado por {by.mention}")
    await refresh_resultado(g, app["edital_id"])


# ───────────── MODAIS ─────────────
class RegistroModal(discord.ui.Modal, title="Registro de civil"):
    nome = discord.ui.TextInput(label="Nome do personagem", max_length=18)
    pid = discord.ui.TextInput(label="ID", max_length=11)

    async def on_submit(self, i: discord.Interaction):
        g = i.guild
        civil = role_of(g, "cargo_civil")
        if not civil:
            return await i.response.send_message("Cargo civil não configurado. Avise a staff.", ephemeral=True)
        nome, pid = self.nome.value.strip(), self.pid.value.strip()
        upsert_user(g.id, i.user.id, nome=nome, game_id=pid)
        aviso = ""
        try:
            await i.user.add_roles(civil, reason="Registro")
            vis = role_of(g, "cargo_visitante")
            if vis and vis in i.user.roles:
                await i.user.remove_roles(vis, reason="Registro")
        except discord.Forbidden:
            return await i.response.send_message(
                "Não consegui alterar seus cargos (o cargo do bot precisa estar acima do Civil e do Visitante).",
                ephemeral=True)
        try:
            await i.user.edit(nick=f"{nome} | {pid}"[:32])
        except discord.Forbidden:
            aviso = "\n⚠️ Não consegui alterar seu apelido (sem permissão)."
        await i.response.send_message(f"✅ Registrado como **{nome} | {pid}**!{aviso}", ephemeral=True)


class CandidaturaModal(discord.ui.Modal):
    def __init__(self, eid, corp, nome="", pid=""):
        super().__init__(title=f"Candidatura — {corp.upper()}")
        self.eid = eid
        self.nome = discord.ui.TextInput(label="Nome", default=nome, max_length=40)
        self.pid = discord.ui.TextInput(label="ID", default=pid, max_length=15)
        self.disp = discord.ui.TextInput(label="Disponibilidade (dias e horários)", max_length=300,
                                         style=discord.TextStyle.paragraph)
        for it in (self.nome, self.pid, self.disp):
            self.add_item(it)

    async def on_submit(self, i: discord.Interaction):
        g = i.guild
        ed = get_edital(self.eid)
        if not ed or ed["status"] != "aberto":
            return await i.response.send_message("Este edital não está mais aberto.", ephemeral=True)
        if active_app(g.id, i.user.id):
            return await i.response.send_message("Você já tem uma candidatura em andamento.", ephemeral=True)
        corp = ed["corp"]
        ch = chan_of(g, f"{corp}:canal_candidaturas")
        if not ch:
            return await i.response.send_message("Canal de candidaturas não configurado. Avise a staff.",
                                                 ephemeral=True)
        await i.response.defer(ephemeral=True)
        aid = new_app(guild_id=g.id, user_id=i.user.id, corp=corp, edital_id=self.eid,
                      nome=self.nome.value.strip(), game_id=self.pid.value.strip(), disp=self.disp.value.strip(),
                      status="pendente", event_ts=None, local=None, descricao=None, motivo=None,
                      cand_msg_id=None, created_ts=int(time.time()))
        view = discord.ui.View(timeout=None)
        view.add_item(AppBtn("ace", aid))
        view.add_item(AppBtn("rec", aid))
        av = role_of(g, f"{corp}:cargo_avaliador")
        msg = await ch.send(content=av.mention if av else None, embed=app_embed(get_app(aid)), view=view,
                            allowed_mentions=discord.AllowedMentions(roles=True))
        set_app(aid, cand_msg_id=msg.id)
        await refresh_painel(g, ed)
        await i.followup.send("✅ Candidatura enviada! Aguarde a análise dos avaliadores.", ephemeral=True)


class AceitarModal(discord.ui.Modal, title="Aceitar candidatura"):
    dia = discord.ui.TextInput(label="Data (DD/MM/AAAA)", placeholder="25/12/2026", max_length=10)
    hora = discord.ui.TextInput(label="Hora (HH:MM)", placeholder="20:00", max_length=5)
    local = discord.ui.TextInput(label="Local", max_length=100)
    motivo = discord.ui.TextInput(label="Motivo", style=discord.TextStyle.paragraph, max_length=400)
    descricao = discord.ui.TextInput(label="Descrição (opcional)", style=discord.TextStyle.paragraph,
                                     max_length=400, required=False)

    def __init__(self, aid):
        super().__init__()
        self.aid = aid

    async def on_submit(self, i: discord.Interaction):
        ts = parse_ts(self.dia.value, self.hora.value)
        if ts is None:
            return await i.response.send_message("Data/hora inválida. Use DD/MM/AAAA e HH:MM.", ephemeral=True)
        if ts < time.time() + (PRAZO_RESPOSTA_H + 1) * 3600:
            return await i.response.send_message(
                f"Marque com mais de {PRAZO_RESPOSTA_H + 1}h de antecedência "
                f"(o candidato responde até {PRAZO_RESPOSTA_H}h antes).", ephemeral=True)
        app = get_app(self.aid)
        if app["status"] != "pendente":
            return await i.response.send_message("Essa candidatura já foi processada.", ephemeral=True)
        await i.response.defer(ephemeral=True)
        g, corp = i.guild, app["corp"]
        ed = get_edital(app["edital_id"])
        desc = (self.descricao.value or "").strip()
        set_app(self.aid, status="aceito", event_ts=ts, local=self.local.value.strip(),
                descricao=desc, motivo=self.motivo.value.strip())
        e = discord.Embed(title=f"✅ Candidatura aceita — {ed_title(ed)} · {nm(corp)}", color=0x3498DB,
                          description=f"**Motivo:** {self.motivo.value.strip()}")
        e.add_field(name="📅 Data", value=f"<t:{ts}:F>", inline=False)
        e.add_field(name="📍 Local", value=self.local.value.strip(), inline=False)
        if desc:
            e.add_field(name="📝 Descrição", value=desc, inline=False)
        e.add_field(name="⏰ Responda até", inline=False,
                    value=f"<t:{ts - PRAZO_RESPOSTA_H * 3600}:F>\nSem resposta, você perde a vaga e o cargo de candidato.")
        v = discord.ui.View(timeout=None)
        v.add_item(AppBtn("pre", self.aid))
        v.add_item(AppBtn("jus", self.aid))
        if not await send_dm(app["user_id"], e, v):
            set_app(self.aid, status="pendente", event_ts=None)
            return await i.followup.send("❌ Não consegui enviar DM ao candidato (DM fechada). Peça para ele abrir.",
                                         ephemeral=True)
        await change_roles(g, app["user_id"], add=[role_of(g, f"{corp}:cargo_candidato")])
        await edit_cards(g, self.aid, extra=f"Aceito por {i.user.mention}: {self.motivo.value.strip()}")
        await refresh_resultado(g, app["edital_id"])
        await i.followup.send("✅ Candidato aceito e avisado no privado.", ephemeral=True)


class RecusarModal(discord.ui.Modal, title="Motivo"):
    motivo = discord.ui.TextInput(label="Motivo", style=discord.TextStyle.paragraph, max_length=400)

    def __init__(self, aid, final):
        super().__init__()
        self.aid, self.final = aid, final

    async def on_submit(self, i: discord.Interaction):
        app = get_app(self.aid)
        if app["status"] != ("confirmado" if self.final else "pendente"):
            return await i.response.send_message("Essa candidatura já foi processada.", ephemeral=True)
        await i.response.defer(ephemeral=True)
        await do_reprovar(i.guild, app, self.motivo.value.strip(), i.user, self.final)
        await i.followup.send("❌ Candidato notificado.", ephemeral=True)


class JustificarModal(discord.ui.Modal, title="Justificar falta"):
    motivo = discord.ui.TextInput(label="Justificativa", style=discord.TextStyle.paragraph, max_length=400)

    def __init__(self, aid):
        super().__init__()
        self.aid = aid

    async def on_submit(self, i: discord.Interaction):
        app = get_app(self.aid)
        if app["status"] != "aceito" or time.time() >= app["event_ts"] - PRAZO_RESPOSTA_H * 3600:
            return await i.response.send_message("O prazo já encerrou ou você já respondeu.", ephemeral=True)
        g = client.get_guild(app["guild_id"])
        set_app(self.aid, status="justificado")
        await volta_cidadao(g, app["user_id"], app["corp"])
        await i.response.edit_message(embed=discord.Embed(
            title="📝 Falta justificada", color=0x95A5A6,
            description="Sua justificativa foi enviada. Você pode se candidatar a outro edital quando quiser."),
            view=None)
        ch = chan_of(g, f"{app['corp']}:canal_candidaturas")
        if ch:
            await ch.send(embed=discord.Embed(
                title="📝 Falta justificada", color=0x95A5A6,
                description=f"<@{app['user_id']}> ({app['nome']} | {app['game_id']})\n**Motivo:** {self.motivo.value}"))
        await edit_cards(g, self.aid, extra="Candidato justificou a falta.")
        await refresh_resultado(g, app["edital_id"])


class VagasModal(discord.ui.Modal, title="Publicar edital"):
    vagas = discord.ui.TextInput(label="Número de vagas", placeholder="5", max_length=4)

    def __init__(self, corp):
        super().__init__()
        self.corp = corp

    async def on_submit(self, i: discord.Interaction):
        g, corp = i.guild, self.corp
        if not self.vagas.value.strip().isdigit() or int(self.vagas.value) < 1:
            return await i.response.send_message("Informe um número de vagas válido (1 ou mais).", ephemeral=True)
        miss = missing_cfg(g, corp)
        if miss:
            return await i.response.send_message("Faltam configurar (peça ao dono, em /configurar): "
                                                 + ", ".join(miss), ephemeral=True)
        ch = chan_of(g, f"{corp}:canal_edital")
        await i.response.defer(ephemeral=True)
        ano = datetime.now(TZ).year
        eid = new_edital(g.id, corp, int(self.vagas.value), ano)
        ed = get_edital(eid)
        try:
            msg = await ch.send(embed=panel_embed(ed), view=ed_view(ed))
        except discord.HTTPException:
            drop_edital(eid)
            return await i.followup.send(f"Não consegui enviar em {ch.mention} (sem permissão?).", ephemeral=True)
        set_edital(eid, panel_ch=ch.id, panel_msg_id=msg.id)
        await i.followup.send(f"📢 **{ed_title(ed)}** publicado em {ch.mention}.", ephemeral=True)


# ───────────── BOTÕES / SELECT PERSISTENTES ─────────────
class RegistrarBtn(discord.ui.DynamicItem[discord.ui.Button], template=r"reg:open"):
    def __init__(self):
        super().__init__(discord.ui.Button(label="Registrar-se", style=discord.ButtonStyle.primary,
                                           emoji="📝", custom_id="reg:open"))

    @classmethod
    async def from_custom_id(cls, interaction, item, match):
        return cls()

    async def callback(self, i: discord.Interaction):
        civil = role_of(i.guild, "cargo_civil")
        if civil and civil in i.user.roles:
            return await i.response.send_message("Você já está registrado.", ephemeral=True)
        await i.response.send_modal(RegistroModal())


class EdBtn(discord.ui.DynamicItem[discord.ui.Button], template=r"ed:(?P<act>apply|close):(?P<id>\d+)"):
    def __init__(self, act, eid, disabled=False):
        label, style, emoji = (("Candidatar-se", discord.ButtonStyle.success, "📝") if act == "apply"
                               else ("Encerrar edital", discord.ButtonStyle.secondary, "🔒"))
        super().__init__(discord.ui.Button(label=label, style=style, emoji=emoji, disabled=disabled,
                                           custom_id=f"ed:{act}:{eid}"))
        self.act, self.eid = act, eid

    @classmethod
    async def from_custom_id(cls, interaction, item, match):
        return cls(match["act"], int(match["id"]))

    async def callback(self, i: discord.Interaction):
        g = i.guild
        ed = get_edital(self.eid)

        async def deny(msg):
            await i.response.send_message(msg, ephemeral=True)

        if not ed:
            return await deny("Edital não encontrado.")
        if self.act == "close":
            if not can_evaluate(i.user, ed["corp"]):
                return await deny("Apenas avaliadores desta corporação podem encerrar o edital.")
            set_edital(self.eid, status="encerrado")
            await refresh_painel(g, get_edital(self.eid))
            return await deny("🔒 Edital encerrado. Novas candidaturas estão bloqueadas.")
        if ed["status"] != "aberto":
            return await deny("As inscrições deste edital estão encerradas.")
        civil = role_of(g, "cargo_civil")
        if not civil or civil not in i.user.roles:
            return await deny("Apenas **civis registrados** podem se candidatar. Registre-se primeiro.")
        until = blocked_until(g.id, i.user.id)
        if until > time.time():
            return await deny(f"⛔ Você está proibido de se candidatar até <t:{until}:F>.")
        if active_app(g.id, i.user.id):
            return await deny("Você já tem uma candidatura em andamento.")
        r = get_user(g.id, i.user.id) or {}
        await i.response.send_modal(CandidaturaModal(self.eid, ed["corp"], r.get("nome") or "", r.get("game_id") or ""))


BTN = {
    "ace": ("Aceitar", discord.ButtonStyle.success, "✅"),
    "rec": ("Recusar", discord.ButtonStyle.danger, "🚫"),
    "pre": ("Marcar presença", discord.ButtonStyle.success, "✅"),
    "jus": ("Justificar falta", discord.ButtonStyle.secondary, "📝"),
    "apv": ("Aprovar (entra na corporação)", discord.ButtonStyle.success, "🎖️"),
    "rpv": ("Reprovar", discord.ButtonStyle.danger, "❌"),
}


class AppBtn(discord.ui.DynamicItem[discord.ui.Button], template=r"ev:(?P<act>[a-z]+):(?P<id>\d+)"):
    def __init__(self, act, aid):
        label, style, emoji = BTN[act]
        super().__init__(discord.ui.Button(label=label, style=style, emoji=emoji, custom_id=f"ev:{act}:{aid}"))
        self.act, self.aid = act, aid

    @classmethod
    async def from_custom_id(cls, interaction, item, match):
        return cls(match["act"], int(match["id"]))

    async def callback(self, i: discord.Interaction):
        app = get_app(self.aid)

        async def deny(msg):
            await i.response.send_message(msg, ephemeral=True)

        if not app:
            return await deny("Candidatura não encontrada.")

        # ── avaliadores
        if self.act in ("ace", "rec", "apv", "rpv"):
            if not can_evaluate(i.user, app["corp"]):
                return await deny("Apenas avaliadores desta corporação podem usar este botão.")
            etapa = "pendente" if self.act in ("ace", "rec") else "confirmado"
            if app["status"] != etapa:
                return await deny("Essa candidatura já foi processada ou não está nesta etapa.")
            if self.act == "ace":
                return await i.response.send_modal(AceitarModal(self.aid))
            if self.act == "rec":
                return await i.response.send_modal(RecusarModal(self.aid, final=False))
            if self.act == "rpv":
                return await i.response.send_modal(RecusarModal(self.aid, final=True))
            ed = get_edital(app["edital_id"])
            aprov = sum(1 for a in apps_of_edital(ed["id"]) if a["status"] == "aprovado")
            if BLOQUEAR_ACIMA_DAS_VAGAS and aprov >= ed["vagas"]:
                return await deny(f"As {ed['vagas']} vagas deste edital já foram preenchidas.")
            await i.response.defer(ephemeral=True)
            await do_aprovar(i.guild, app, i.user)
            return await i.followup.send("🎖️ Candidato aprovado.", ephemeral=True)

        # ── candidato (DM)
        if i.user.id != app["user_id"]:
            return await deny("Este botão não é para você.")
        if app["status"] != "aceito" or time.time() >= app["event_ts"] - PRAZO_RESPOSTA_H * 3600:
            return await deny("O prazo para responder já encerrou ou você já respondeu.")
        if self.act == "jus":
            return await i.response.send_modal(JustificarModal(self.aid))
        g = client.get_guild(app["guild_id"])
        set_app(self.aid, status="confirmado")
        await i.response.edit_message(embed=discord.Embed(
            title="✅ Presença confirmada", color=0x2ECC71,
            description=f"Te esperamos em <t:{app['event_ts']}:F>\n📍 {app['local']}"), view=None)
        await refresh_resultado(g, app["edital_id"])


class ResSelect(discord.ui.DynamicItem[discord.ui.Select], template=r"rs:(?P<id>\d+)"):
    def __init__(self, eid, options=None):
        super().__init__(discord.ui.Select(
            placeholder="Selecione um candidato para dar o resultado", custom_id=f"rs:{eid}",
            options=options or [discord.SelectOption(label="-", value="0")]))
        self.eid = eid

    @classmethod
    async def from_custom_id(cls, interaction, item, match):
        return cls(int(match["id"]))

    async def callback(self, i: discord.Interaction):
        aid = int(i.data["values"][0])
        app = get_app(aid)
        if not app or app["status"] != "confirmado":
            return await i.response.send_message("Esse candidato já recebeu resultado.", ephemeral=True)
        if not can_evaluate(i.user, app["corp"]):
            return await i.response.send_message("Apenas avaliadores desta corporação podem dar resultado.",
                                                 ephemeral=True)
        v = discord.ui.View(timeout=300)
        v.add_item(AppBtn("apv", aid))
        v.add_item(AppBtn("rpv", aid))
        await i.response.send_message(f"Resultado de **{app['nome']} | {app['game_id']}** — <@{app['user_id']}>:",
                                      view=v, ephemeral=True)


# ───────────── VERIFICAÇÃO PERIÓDICA ─────────────
@tasks.loop(seconds=60)
async def watcher():
    now = int(time.time())
    for a in [x for x in list(STATE["apps"].values())
              if x["status"] == "aceito" and x["event_ts"] <= now + PRAZO_RESPOSTA_H * 3600]:
        try:
            g = client.get_guild(a["guild_id"])
            if not g:
                continue
            set_app(a["id"], status="expirado")
            until = block(g.id, a["user_id"])
            await volta_cidadao(g, a["user_id"], a["corp"])
            txt = "Você não respondeu a tempo e perdeu a vaga e o cargo de candidato."
            if until:
                txt += f"\nVocê não poderá se candidatar até <t:{until}:F>."
            await send_dm(a["user_id"], discord.Embed(title="⌛ Prazo encerrado", color=0xE74C3C, description=txt))
            await edit_cards(g, a["id"], extra="Candidato não respondeu dentro do prazo.")
            await refresh_resultado(g, a["edital_id"])
        except Exception as ex:
            print("watcher:", ex)


@watcher.before_loop
async def _wait():
    await client.wait_until_ready()
    await state_ready.wait()


# ───────────── SERVIDOR WEB (mantém o Render acordado) ─────────────
async def start_web():
    async def home(_):
        return web.Response(text="Bot de editais online ✅")

    app = web.Application()
    app.router.add_get("/", home)
    app.router.add_get("/health", home)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", int(os.getenv("PORT", "8080"))).start()


@tasks.loop(minutes=10)
async def keep_alive():
    url = os.getenv("RENDER_EXTERNAL_URL")
    if not url:
        return
    try:
        async with aiohttp.ClientSession() as sess:
            async with sess.get(url, timeout=aiohttp.ClientTimeout(total=15)):
                pass
    except Exception as ex:
        print("keep_alive:", ex)


@keep_alive.before_loop
async def _wait_ka():
    await client.wait_until_ready()


# ───────────── CONFIGURAÇÃO (/configurar – só o dono) ─────────────
def fmt(kind, vid):
    if not vid:
        return "❌ não definido"
    return f"<@&{vid}>" if kind == "role" else f"<#{vid}>"


def ckey(scope, field):
    return field if scope == "geral" else f"{scope}:{field}"


def fields_of(scope):
    if scope == "geral":
        return GERAL_F
    return CORP_F if scope in CORPS else FACCAO_F


def scope_name(g, scope):
    if scope == "geral":
        return "⚙️ Geral (Visitante / Civil / Registro / Logs)"
    n, em, _ = org_info(g.id, scope)
    return f"{em} {n}"


def scope_ok(g, scope):
    ok = all(cfg(g.id, ckey(scope, f)) for f in fields_of(scope))
    if scope != "geral":
        ok = ok and bool(STATE["cargos"].get(f"{g.id}:{scope}"))
    return ok


def missing_cfg(g, scope):
    """Campos que faltam configurar para publicar o painel."""
    if scope == "registro":
        keys = [(f, f) for f in ("cargo_civil", "canal_registro")]
    else:
        keys = [(f, f) for f in ("cargo_civil", "cargo_cidadao")] + [(f, f"{scope}:{f}") for f in CORP_F]
    return [FIELDS[f][1] for f, k in keys if not cfg(g.id, k)]


def main_embed(g):
    lines = [f"{'✅' if scope_ok(g, s) else '⚠️'} {scope_name(g, s)}" for s in ["geral", *guild_orgs(g.id)]]
    e = discord.Embed(title="⚙️ Configuração do servidor", color=0x2B2D31,
                      description="Escolha abaixo o que quer configurar. Em cada corporação, UPA ou facção "
                                  "você define os cargos e, em **Cargos da setagem**, o cargo + a sigla do apelido.")
    e.add_field(name="Status", value="\n".join(lines)[:1024])
    if g.id not in STORES or not STORES[g.id]["ok"]:
        e.set_footer(text=f"⚠️ Não consegui criar/ler o canal #{STORE_CHANNEL_NAME}: nada será salvo. "
                          "Dê ao bot a permissão Gerenciar Canais.")
    return e


def scope_embed(g, scope):
    e = discord.Embed(title=f"Configurando: {scope_name(g, scope)}", color=0x2B2D31,
                      description="Escolha o campo no menu, depois selecione o cargo/canal.")
    for f in fields_of(scope):
        kind, label = FIELDS[f]
        e.add_field(name=label, value=fmt(kind, cfg(g.id, ckey(scope, f))), inline=False)
    if scope != "geral":
        e.add_field(name="Cargos da setagem", value=f"{len(STATE['cargos'].get(f'{g.id}:{scope}', []))} configurado(s)",
                    inline=False)
    return e


def cargos_embed(g, scope):
    cs = STATE["cargos"].get(f"{g.id}:{scope}", [])
    tipo = org_info(g.id, scope)[2]
    fmt_txt = "`nome | id`" if tipo == "faccao" else "`[ SIGLA | nome | id ]`"
    lines = [f"<@&{c['role_id']}> — `{c['sigla'] or '-'}`" for c in cs] or ["_Nenhum cargo ainda._"]
    return discord.Embed(title=f"Cargos da setagem — {scope_name(g, scope)}", color=0x2B2D31,
                         description=f"Apelido gerado: {fmt_txt}\n\n" + "\n".join(lines))


class NovaFaccaoModal(discord.ui.Modal, title="Adicionar facção"):
    nome = discord.ui.TextInput(label="Nome da facção", max_length=40)

    async def on_submit(self, i: discord.Interaction):
        g = i.guild
        if sum(1 for k in STATE["orgs"] if k.startswith(f"{g.id}:")) >= 10:
            return await i.response.send_message("Limite de 10 facções por servidor.", ephemeral=True)
        key = f"fac{next_seq('orgs')}"
        STATE["orgs"][f"{g.id}:{key}"] = {"nome": self.nome.value.strip()}
        save(g.id)
        await i.response.edit_message(embed=scope_embed(g, key), view=CfgView(key))


class ConfigMainView(discord.ui.View):
    def __init__(self, g):
        super().__init__(timeout=600)
        opts = [discord.SelectOption(label="Geral (Visitante / Civil / Registro / Logs)", value="geral", emoji="⚙️")]
        opts += [discord.SelectOption(label=n[:100], value=k, emoji=em) for k, (n, em, _) in guild_orgs(g.id).items()]
        opts.append(discord.SelectOption(label="Adicionar facção", value="__nova__", emoji="➕"))
        sel = discord.ui.Select(placeholder="O que deseja configurar?", options=opts[:25])
        sel.callback = self.pick
        self.add_item(sel)

    async def pick(self, i: discord.Interaction):
        scope = i.data["values"][0]
        if scope == "__nova__":
            return await i.response.send_modal(NovaFaccaoModal())
        await i.response.edit_message(embed=scope_embed(i.guild, scope), view=CfgView(scope))


class CfgView(discord.ui.View):
    def __init__(self, scope, field=None):
        super().__init__(timeout=600)
        self.scope, self.field, self.value_item = scope, field, None
        opts = [discord.SelectOption(label=FIELDS[f][1][:100], value=f, default=(f == field))
                for f in fields_of(scope)]
        if scope != "geral":
            opts.append(discord.SelectOption(label="Cargos da setagem (cargo + sigla)", value="cargos", emoji="🎖️"))
        sel = discord.ui.Select(placeholder="Campo para configurar...", row=0, options=opts)
        sel.callback = self.on_field
        self.add_item(sel)
        if field:
            if FIELDS[field][0] == "role":
                self.value_item = discord.ui.RoleSelect(placeholder="Selecione o cargo", row=1)
            else:
                self.value_item = discord.ui.ChannelSelect(placeholder="Selecione o canal", row=1,
                                                           channel_types=[discord.ChannelType.text])
            self.value_item.callback = self.on_value
            self.add_item(self.value_item)
        back = discord.ui.Button(label="Voltar", style=discord.ButtonStyle.secondary, emoji="⬅️", row=2)
        back.callback = self.on_back
        self.add_item(back)
        if scope != "geral" and scope not in CORPS:
            rm = discord.ui.Button(label="Excluir facção", style=discord.ButtonStyle.danger, emoji="🗑️", row=2)
            rm.callback = self.on_delete
            self.add_item(rm)

    async def on_field(self, i: discord.Interaction):
        val = i.data["values"][0]
        if val == "cargos":
            return await i.response.edit_message(embed=cargos_embed(i.guild, self.scope),
                                                 view=CargosView(i.guild, self.scope))
        await i.response.edit_message(embed=scope_embed(i.guild, self.scope), view=CfgView(self.scope, val))

    async def on_value(self, i: discord.Interaction):
        set_cfg(i.guild.id, ckey(self.scope, self.field), self.value_item.values[0].id)
        await i.response.edit_message(embed=scope_embed(i.guild, self.scope), view=CfgView(self.scope, self.field))

    async def on_back(self, i: discord.Interaction):
        await i.response.edit_message(embed=main_embed(i.guild), view=ConfigMainView(i.guild))

    async def on_delete(self, i: discord.Interaction):
        g, p = i.guild, f"{i.guild.id}:{self.scope}"
        STATE["orgs"].pop(p, None)
        STATE["cargos"].pop(p, None)
        for k in [k for k in STATE["config"] if k.startswith(p + ":")]:
            STATE["config"].pop(k)
        save(g.id)
        await i.response.edit_message(embed=main_embed(g), view=ConfigMainView(g))


class SiglaModal(discord.ui.Modal, title="Sigla do cargo"):
    def __init__(self, scope, role_id, obrigatoria):
        super().__init__()
        self.scope, self.role_id = scope, role_id
        self.sigla = discord.ui.TextInput(label="Sigla no apelido (ex.: CMD, CB, SD)", max_length=12,
                                          required=obrigatoria)
        self.add_item(self.sigla)

    async def on_submit(self, i: discord.Interaction):
        g = i.guild
        lst = STATE["cargos"].setdefault(f"{g.id}:{self.scope}", [])
        sigla = (self.sigla.value or "").strip().upper()
        for c in lst:
            if c["role_id"] == self.role_id:
                c["sigla"] = sigla
                break
        else:
            if len(lst) >= 25:
                return await i.response.send_message("Limite de 25 cargos por organização.", ephemeral=True)
            lst.append({"role_id": self.role_id, "sigla": sigla})
        save(g.id)
        await i.response.edit_message(embed=cargos_embed(g, self.scope), view=CargosView(g, self.scope))


class CargosView(discord.ui.View):
    def __init__(self, g, scope):
        super().__init__(timeout=600)
        self.scope = scope
        add = discord.ui.RoleSelect(placeholder="Adicionar / atualizar cargo (selecione o cargo)", row=0)
        add.callback = self.on_add
        self.add_item(add)
        self.add_sel = add
        cs = STATE["cargos"].get(f"{g.id}:{scope}", [])
        if cs:
            opts = []
            for c in cs[:25]:
                r = g.get_role(c["role_id"])
                opts.append(discord.SelectOption(label=f"{r.name if r else 'cargo apagado'} [{c['sigla'] or '-'}]"[:100],
                                                 value=str(c["role_id"])))
            rem = discord.ui.Select(placeholder="Remover cargo", options=opts, row=1)
            rem.callback = self.on_remove
            self.add_item(rem)
        back = discord.ui.Button(label="Voltar", style=discord.ButtonStyle.secondary, emoji="⬅️", row=2)
        back.callback = self.on_back
        self.add_item(back)

    async def on_add(self, i: discord.Interaction):
        tipo = org_info(i.guild.id, self.scope)[2]
        await i.response.send_modal(SiglaModal(self.scope, self.add_sel.values[0].id, tipo != "faccao"))

    async def on_remove(self, i: discord.Interaction):
        rid = int(i.data["values"][0])
        k = f"{i.guild.id}:{self.scope}"
        STATE["cargos"][k] = [c for c in STATE["cargos"].get(k, []) if c["role_id"] != rid]
        save(i.guild.id)
        await i.response.edit_message(embed=cargos_embed(i.guild, self.scope), view=CargosView(i.guild, self.scope))

    async def on_back(self, i: discord.Interaction):
        await i.response.edit_message(embed=scope_embed(i.guild, self.scope), view=CfgView(self.scope))


@client.tree.command(name="configurar", description="Configurar cargos, canais, facções e setagens (só o dono)")
@app_commands.guild_only()
async def configurar(i: discord.Interaction):
    if not is_owner(i.user):
        return await i.response.send_message("Apenas o dono do servidor pode usar este comando.", ephemeral=True)
    await i.response.send_message(embed=main_embed(i.guild), view=ConfigMainView(i.guild), ephemeral=True)


# ───────────── /painel (publicar edital / registro) ─────────────
def pub_key(scope):
    return "canal_registro" if scope == "registro" else f"{scope}:canal_edital"


def pub_embed(g, scope):
    nome = "📝 Painel de registro" if scope == "registro" else f"{CORPS[scope][1]} Edital — {nm(scope)}"
    e = discord.Embed(title=nome, color=0x2B2D31,
                      description="Escolha o canal onde o painel será publicado e clique em **Publicar**.")
    e.add_field(name="Canal", value=fmt("channel", cfg(g.id, pub_key(scope))))
    return e


class PainelView(discord.ui.View):
    def __init__(self, member):
        super().__init__(timeout=600)
        opts = [discord.SelectOption(label=n[:100], value=k, emoji=em)
                for k, (n, em) in CORPS.items() if can_manage(member, k) and org_active(member.guild.id, k)]
        if is_owner(member):
            opts.append(discord.SelectOption(label="Registrar-se (painel de registro)", value="registro", emoji="📝"))
        sel = discord.ui.Select(placeholder="Escolha o painel que deseja publicar...", options=opts[:25])
        sel.callback = self.pick
        self.add_item(sel)

    async def pick(self, i: discord.Interaction):
        scope = i.data["values"][0]
        await i.response.edit_message(embed=pub_embed(i.guild, scope), view=PubView(scope))


class PubView(discord.ui.View):
    def __init__(self, scope):
        super().__init__(timeout=600)
        self.scope = scope
        self.chan = discord.ui.ChannelSelect(placeholder="Canal onde o painel será publicado", row=0,
                                             channel_types=[discord.ChannelType.text])
        self.chan.callback = self.on_channel
        pub = discord.ui.Button(label="Publicar", style=discord.ButtonStyle.success, emoji="📤", row=1)
        pub.callback = self.on_publish
        back = discord.ui.Button(label="Voltar", style=discord.ButtonStyle.secondary, emoji="⬅️", row=1)
        back.callback = self.on_back
        for it in (self.chan, pub, back):
            self.add_item(it)

    def allowed(self, member):
        return is_owner(member) if self.scope == "registro" else can_manage(member, self.scope)

    async def on_channel(self, i: discord.Interaction):
        if not self.allowed(i.user):
            return await i.response.send_message("Sem permissão.", ephemeral=True)
        set_cfg(i.guild.id, pub_key(self.scope), self.chan.values[0].id)
        await i.response.edit_message(embed=pub_embed(i.guild, self.scope), view=PubView(self.scope))

    async def on_back(self, i: discord.Interaction):
        await i.response.edit_message(embed=discord.Embed(title="📢 Publicar painel", color=0x2B2D31,
                                                          description="Escolha o painel no menu."),
                                      view=PainelView(i.user))

    async def on_publish(self, i: discord.Interaction):
        g, scope = i.guild, self.scope
        if not self.allowed(i.user):
            return await i.response.send_message("Sem permissão.", ephemeral=True)
        ch = chan_of(g, pub_key(scope))
        if not ch:
            return await i.response.send_message("Selecione primeiro o canal no menu acima.", ephemeral=True)
        if scope != "registro":
            return await i.response.send_modal(VagasModal(scope))
        miss = missing_cfg(g, "registro")
        if miss:
            return await i.response.send_message("Faltam configurar (em /configurar): " + ", ".join(miss),
                                                 ephemeral=True)
        v = discord.ui.View(timeout=None)
        v.add_item(RegistrarBtn())
        e = discord.Embed(title="📝 Registro de Civil", color=0x3498DB,
                          description="Clique no botão abaixo e informe seu **nome** e **ID**.\n"
                                      "Você receberá o cargo de civil e seu apelido será ajustado para `Nome | ID`.")
        try:
            await ch.send(embed=e, view=v)
        except discord.HTTPException:
            return await i.response.send_message(f"Sem permissão para enviar em {ch.mention}.", ephemeral=True)
        await i.response.send_message(f"📤 Painel de registro publicado em {ch.mention}.", ephemeral=True)


@client.tree.command(name="painel", description="Publicar o painel de edital de uma corporação ou o de registro")
@app_commands.guild_only()
async def painel(i: discord.Interaction):
    if not (is_owner(i.user) or any_gestor(i.user)):
        return await i.response.send_message("Você não tem permissão para usar este comando.", ephemeral=True)
    await i.response.send_message(embed=discord.Embed(title="📢 Publicar painel", color=0x2B2D31,
                                                      description="Escolha o painel no menu."),
                                  view=PainelView(i.user), ephemeral=True)


# ───────────── /limpar ─────────────
@client.tree.command(name="limpar", description="Zera a numeração dos editais de uma corporação (volta ao 001)")
@app_commands.describe(corporacao="Corporação que terá a numeração zerada")
@app_commands.choices(corporacao=[app_commands.Choice(name=v[0], value=k) for k, v in CORPS.items()])
@app_commands.guild_only()
async def limpar(i: discord.Interaction, corporacao: app_commands.Choice[str]):
    corp = corporacao.value
    if not can_manage(i.user, corp):
        return await i.response.send_message("Você não tem permissão para limpar esta corporação.", ephemeral=True)
    ano = datetime.now(TZ).year
    reset_counter(i.guild.id, corp, ano)
    await i.response.send_message(f"🧹 Numeração de **{nm(corp)}** zerada. O próximo será "
                                  f"**Edital 001-{ano}**.", ephemeral=True)


# ───────────── /setagem ─────────────
def setable_orgs(member):
    g = member.guild
    return [k for k in guild_orgs(g.id) if org_active(g.id, k) and can_manage(member, k)]


def setagem_embed(g, org, cargo_idx=None, member_id=None):
    n, em, tipo = org_info(g.id, org)
    cs = STATE["cargos"].get(f"{g.id}:{org}", [])
    e = discord.Embed(title=f"{em} Setagem — {n}", color=0x3498DB)
    if not cs:
        e.description = "Nenhum cargo configurado. Peça ao dono: **/configurar → Cargos da setagem**."
        return e
    e.description = "Escolha o **cargo** e o **membro**, depois clique em **Continuar**."
    e.add_field(name="Formato do apelido", value="`nome | id`" if tipo == "faccao" else "`[ SIGLA | nome | id ]`")
    if cargo_idx is not None and cargo_idx < len(cs):
        c = cs[cargo_idx]
        e.add_field(name="Cargo", value=f"<@&{c['role_id']}>" + (f" · `{c['sigla']}`" if c["sigla"] else ""))
    e.add_field(name="Membro", value=f"<@{member_id}>" if member_id else "—")
    return e


class SetagemOrgView(discord.ui.View):
    def __init__(self, g, orgs):
        super().__init__(timeout=600)
        info = guild_orgs(g.id)
        opts = [discord.SelectOption(label=info[k][0][:100], value=k, emoji=info[k][1]) for k in orgs[:25]]
        sel = discord.ui.Select(placeholder="Escolha a corporação, UPA ou facção...", options=opts)
        sel.callback = self.pick
        self.add_item(sel)

    async def pick(self, i: discord.Interaction):
        org = i.data["values"][0]
        if not can_manage(i.user, org):
            return await i.response.send_message("Sem permissão para esta organização.", ephemeral=True)
        await i.response.edit_message(embed=setagem_embed(i.guild, org), view=SetagemView(i.guild, org))


class SetagemView(discord.ui.View):
    def __init__(self, g, org, cargo_idx=None, member_id=None):
        super().__init__(timeout=600)
        self.org, self.cargo_idx, self.member_id = org, cargo_idx, member_id
        cs = STATE["cargos"].get(f"{g.id}:{org}", [])
        if cs:
            opts = []
            for idx, c in enumerate(cs[:25]):
                r = g.get_role(c["role_id"])
                label = (r.name if r else "cargo apagado") + (f" [{c['sigla']}]" if c["sigla"] else "")
                opts.append(discord.SelectOption(label=label[:100], value=str(idx), default=(idx == cargo_idx)))
            sel = discord.ui.Select(placeholder="1) Escolha o cargo", options=opts, row=0)
            sel.callback = self.on_cargo
            self.add_item(sel)
            self.user_sel = discord.ui.UserSelect(placeholder="2) Escolha o membro", row=1)
            self.user_sel.callback = self.on_member
            self.add_item(self.user_sel)
            go = discord.ui.Button(label="Continuar", style=discord.ButtonStyle.success, emoji="➡️", row=2)
            go.callback = self.on_go
            self.add_item(go)
        back = discord.ui.Button(label="Voltar", style=discord.ButtonStyle.secondary, emoji="⬅️", row=2)
        back.callback = self.on_back
        self.add_item(back)

    async def on_cargo(self, i: discord.Interaction):
        idx = int(i.data["values"][0])
        await i.response.edit_message(embed=setagem_embed(i.guild, self.org, idx, self.member_id),
                                      view=SetagemView(i.guild, self.org, idx, self.member_id))

    async def on_member(self, i: discord.Interaction):
        mid = self.user_sel.values[0].id
        await i.response.edit_message(embed=setagem_embed(i.guild, self.org, self.cargo_idx, mid),
                                      view=SetagemView(i.guild, self.org, self.cargo_idx, mid))

    async def on_go(self, i: discord.Interaction):
        if self.cargo_idx is None or not self.member_id:
            return await i.response.send_message("Escolha o cargo **e** o membro antes de continuar.", ephemeral=True)
        if not can_manage(i.user, self.org):
            return await i.response.send_message("Sem permissão para esta organização.", ephemeral=True)
        u = get_user(i.guild.id, self.member_id) or {}
        await i.response.send_modal(SetagemModal(self.org, self.cargo_idx, self.member_id,
                                                 u.get("nome") or "", u.get("game_id") or ""))

    async def on_back(self, i: discord.Interaction):
        orgs = setable_orgs(i.user)
        await i.response.edit_message(embed=discord.Embed(title="🎖️ Setagem", color=0x3498DB,
                                                          description="Escolha a organização."),
                                      view=SetagemOrgView(i.guild, orgs))


class SetagemModal(discord.ui.Modal, title="Dados da setagem"):
    def __init__(self, org, idx, member_id, nome="", pid=""):
        super().__init__()
        self.org, self.idx, self.member_id = org, idx, member_id
        self.nome = discord.ui.TextInput(label="Nome", default=nome, max_length=30)
        self.pid = discord.ui.TextInput(label="ID", default=pid, max_length=11)
        self.add_item(self.nome)
        self.add_item(self.pid)

    async def on_submit(self, i: discord.Interaction):
        g = i.guild
        if not can_manage(i.user, self.org):
            return await i.response.send_message("Sem permissão para esta organização.", ephemeral=True)
        await i.response.defer(ephemeral=True)
        res = await do_setagem(g, self.org, self.idx, self.member_id, self.nome.value.strip(),
                               self.pid.value.strip(), i.user)
        await i.followup.send(res, ephemeral=True)


async def do_setagem(g, org, idx, member_id, nome, pid, by):
    n, em, tipo = org_info(g.id, org)
    cs = STATE["cargos"].get(f"{g.id}:{org}", [])
    if idx >= len(cs):
        return "❌ Esse cargo não existe mais na configuração."
    c = cs[idx]
    role = g.get_role(c["role_id"])
    member = await member_of(g, member_id)
    if not role:
        return "❌ O cargo configurado foi apagado do servidor. Atualize em /configurar."
    if not member:
        return "❌ Não encontrei esse membro no servidor."
    remove = [r for r in (g.get_role(x["role_id"]) for x in cs if x["role_id"] != c["role_id"]) if r and r in member.roles]
    cand = role_of(g, f"{org}:cargo_candidato")
    if cand and cand in member.roles:
        remove.append(cand)
    try:
        await member.add_roles(role, reason=f"Setagem por {by}")
        if remove:
            await member.remove_roles(*remove, reason=f"Setagem por {by}")
    except discord.Forbidden:
        return "❌ Não consegui alterar os cargos (o cargo do bot precisa estar acima dos cargos da setagem)."
    nick = make_nick(tipo, c["sigla"], nome, pid)
    aviso = ""
    try:
        await member.edit(nick=nick, reason=f"Setagem por {by}")
    except discord.Forbidden:
        aviso = "\n⚠️ Não consegui alterar o apelido (membro com cargo acima do bot, ou dono do servidor)."
    upsert_user(g.id, member.id, nome=nome, game_id=pid)
    log = chan_of(g, "canal_logs")
    if log:
        e = discord.Embed(title=f"🎖️ Setagem — {n}", color=0x3498DB)
        e.add_field(name="Membro", value=member.mention)
        e.add_field(name="Cargo", value=role.mention)
        e.add_field(name="Apelido", value=f"`{nick}`")
        e.add_field(name="Por", value=by.mention)
        try:
            await log.send(embed=e)
        except discord.HTTPException:
            pass
    return f"✅ {member.mention} setado em **{n}** como {role.mention}.\nApelido: `{nick}`{aviso}"


@client.tree.command(name="setagem", description="Setar um membro em uma corporação, UPA ou facção")
@app_commands.guild_only()
async def setagem(i: discord.Interaction):
    orgs = setable_orgs(i.user)
    if not orgs:
        msg = ("Nenhuma organização configurada ainda. Use **/configurar**." if is_owner(i.user)
               else "Você não tem permissão para usar este comando.")
        return await i.response.send_message(msg, ephemeral=True)
    await i.response.send_message(embed=discord.Embed(title="🎖️ Setagem", color=0x3498DB,
                                                      description="Escolha a organização."),
                                  view=SetagemOrgView(i.guild, orgs), ephemeral=True)


if __name__ == "__main__":
    client.run(TOKEN)
