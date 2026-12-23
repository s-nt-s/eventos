from core.web import Driver, WEB, get_text, buildSoup
from core.util import re_or, plain_text, get_obj, get_domain
from typing import Set, Dict, Optional
from functools import cached_property, cache
import logging
from core.cache import TupleCache, HashCache
import json
from core.event import Event, Cinema, Session, Place, Category, FieldNotFound, FieldUnknown, CategoryUnknown, find_book_category
from core.place import Places
from datetime import datetime
import re
import requests
from pytz import timezone
from typing import NamedTuple
from collections import defaultdict
from core.fetcher import Getter
from aiohttp import ClientResponse
from core.md import MD
from portal.base import Base

logger = logging.getLogger(__name__)
S = requests.Session()
S.headers.update({
    'Host': 'api-tienda.madrid-destino.com',
    'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:124.0) Gecko/20100101 Firefox/124.0',
    'Accept': 'application/json, text/plain, */*',
    'Accept-Language': 'es-ES,es;q=0.8,en-US;q=0.5,en;q=0.3',
    'Accept-Encoding': 'gzip, deflate, br',
    'X-SaleChannel': '3c4b1c81-e854-4324-830f-d59bec8cf9a2',
    'X-Locale': 'es',
    'Origin': 'https://tienda.madrid-destino.com',
    'DNT': '1',
    'Connection': 'keep-alive',
    'Referer': 'https://tienda.madrid-destino.com/',
    'Sec-Fetch-Dest': 'empty',
    'Sec-Fetch-Mode': 'cors',
    'Sec-Fetch-Site': 'same-site',
    'Pragma': 'no-cache',
    'Cache-Control': 'no-cache',
    'TE': 'trailers'
})


KO_MORE = (
    None,
    '',
    'imccwem.munimadrid.es'
)


def _get_str(obj: dict, *args: str):
    if not isinstance(obj, dict):
        return None
    for k in args:
        v = obj.get(k)
        if isinstance(v, str):
            v = v.strip()
            if len(v):
                return v


async def rq_to_data(r: ClientResponse):
    if r.status == 404:
        logger.warning(f"status_code={r.status} {r.url}")
        return None
    r.raise_for_status()
    js = await r.json()
    if not isinstance(js, dict):
        raise ValueError(f'{r.url} is not a dict')
    data = js.get('data')
    if not isinstance(data, dict):
        raise ValueError(f'{r.url} is not a {{"data": dict}}')
    return data


class Seat(NamedTuple):
    id: int
    free: int
    zone: str


async def rq_to_info_seats(r: ClientResponse):
    if r.status == 404:
        logger.warning(f"status_code={r.status} {r.url}")
        return None
    r.raise_for_status()
    js = await r.json()
    if not isinstance(js, dict):
        raise ValueError(f'{r.url} is not a dict')
    data = js.get('data')
    metadata = js.get('metadata')
    if not isinstance(data, dict) and not isinstance(metadata, dict):
        raise ValueError(f'{r.url} is not a {{"data": dict, "metadata": dict}}')
    seats = data.get("seats")
    roomZones = metadata.get("roomZones")
    if not isinstance(seats, list) or not isinstance(roomZones, list):
        raise ValueError(f'{r.url} is not a {{"data": {{seats: [...]}}, "metadata": {{roomZones: [...]}}}}')
    dct_roomZones: dict[int, str] = {}
    for r in roomZones:
        dct_roomZones[int(r['id'])] = r['name']
    info_seats: set[Seat] = set()
    for s in seats:
        st = Seat(
            id=s['id'],
            free=s['free'],
            zone=dct_roomZones[int(s['roomZoneId'])]
        )
        info_seats.add(st)
    count: dict[str, int] = dict()
    for st in info_seats:
        if st.free > 0:
            count[st.zone] = count.get(st.zone, 0) + st.free
    return count


async def rq_to_info_soup(r: ClientResponse):
    if r.status == 404:
        logger.warning(f"status_code={r.status} {r.url}")
        return None
    r.raise_for_status()
    info: set[SoupSession] = set()
    soup = buildSoup(str(r.url), await r.text())
    for script in map(get_text, soup.select("script")):
        if not script:
            continue
        for m in re.findall(r'{id:(\d+),[^{}]+,sessionStart:"([\d\-: ]+)"', script):
            info.add(SoupSession(
                id=int(m[0]),
                sessionStart=m[1]
            ))
    tags: set[str] = set()
    room: set[str] = set()
    for txt in map(get_text, soup.select("div.c-mod-bar-event__data span.o-tag")):
        if not txt:
            continue
        if re.search(r"^salas?:\s+", txt, flags=re.I):
            pre, lit = txt.split(":", 1)
            lit = lit.strip()
            pre = pre.lower()
            if pre == "sala":
                room.add(lit)
            elif pre == "salas":
                room.update(re.split(r"\s*,\s*", lit))
            continue
        if re_or(
            txt,
            r"Biblioteca",
            r"Centro Intergeneracional",
            flags=re.I
        ):
            room.add(txt)
            continue
        tags.add(txt)
    a = soup.select_one("a.c-event-sheet__link[href]")
    return SoupInfo(
        url=str(r.url),
        session=tuple(sorted(info)),
        room=tuple(sorted(room)),
        tags=tuple(sorted(tags)),
        more=a.attrs["href"] if a else None
    )


async def rq_to_mapa(r: ClientResponse):
    soup = buildSoup(str(r.url), await r.text())
    mapa_url = str(r.url).rstrip("/")+"/mapa"
    if soup.find("a", href=mapa_url):
        return mapa_url


def timestamp_to_date(timestamp: int):
    tz = timezone('Europe/Madrid')
    d = datetime.fromtimestamp(timestamp, tz)
    return d.strftime("%Y-%m-%d %H:%M")


class SoupSession(NamedTuple):
    id: int
    sessionStart: str

    @staticmethod
    def build(*args, **kwargs):
        obj = get_obj(*args, **kwargs)
        if obj is None:
            return None
        return SoupSession(**obj)


class SoupInfo(NamedTuple):
    url: str
    session: tuple[SoupSession, ...]
    room: tuple[str, ...]
    tags: tuple[str, ...]
    more: Optional[str] = None

    @staticmethod
    def build(*args, **kwargs):
        obj = get_obj(*args, **kwargs)
        if obj is None:
            return None
        ss = obj.get('session')
        obj['session'] = tuple(map(SoupSession.build, ss or []))
        obj['room'] = tuple(obj.get('room', []))
        return SoupInfo(**obj)

    def has_tag(self, *args: str):
        for t in self.tags:
            if re_or(t, *args, flags=re.I):
                return True
        return False


class Data(NamedTuple):
    state: dict
    info: dict[int, dict]
    soup: dict[int, SoupInfo]

    @staticmethod
    def build(*args, **kwargs):
        obj = get_obj(*args, **kwargs)
        if obj is None:
            return None
        for kk, cst in {
            'info': None,
            'soup': SoupInfo.build
        }.items():
            o = {}
            for k, v in obj.get(kk, {}).items():
                if cst:
                    if isinstance(v, dict):
                        v = cst(v)
                    elif isinstance(v, list):
                        v = tuple(map(lambda x: cst(x), v))
                o[int(k)] = v
            obj[kk] = o
        return Data(**obj)


HEADERS = {
    'Host': 'api-tienda.madrid-destino.com',
    'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64; rv:124.0) Gecko/20100101 Firefox/124.0',
    'Accept': 'application/json, text/plain, */*',
    'Accept-Language': 'es-ES,es;q=0.8,en-US;q=0.5,en;q=0.3',
    'Accept-Encoding': 'gzip, deflate, br',
    'X-SaleChannel': '3c4b1c81-e854-4324-830f-d59bec8cf9a2',
    'X-Locale': 'es',
    'Origin': 'https://tienda.madrid-destino.com',
    'DNT': '1',
    'Connection': 'keep-alive',
    'Referer': 'https://tienda.madrid-destino.com/',
    'Sec-Fetch-Dest': 'empty',
    'Sec-Fetch-Mode': 'cors',
    'Sec-Fetch-Site': 'same-site',
    'Pragma': 'no-cache',
    'Cache-Control': 'no-cache',
    'TE': 'trailers'
}


class MadridDestino(Base):
    URL = "https://tienda.madrid-destino.com/es"

    def __init__(self, cache: str | bool = True):
        super().__init__(cache=cache)
        self.__data_getter = Getter(
            onread=rq_to_data,
            headers=HEADERS,
            raise_for_status=False,
            skip=({}, None, tuple(), [])
        )
        self.__info_session_getter = Getter(
            onread=rq_to_info_seats,
            headers=HEADERS,
            raise_for_status=False,
            skip=({}, None, tuple(), [])
        )
        self.__soup_getter = Getter(
            onread=rq_to_info_soup,
            headers=HEADERS,
            raise_for_status=False,
            skip=({}, None, tuple(), [])
        )
        self.__map_getter = Getter(
            onread=rq_to_mapa,
            headers=HEADERS,
            raise_for_status=False,
            skip=({}, None, tuple(), []),
            max_concurrency=10,
            timeout=60,
        )

    @TupleCache("rec/madriddestino/data.json", builder=Data.build)
    def __get_data(self):
        state = self.get_state_from_url(MadridDestino.URL)
        info_url: dict[str, int] = {}
        soup_url: dict[str, int] = {}
        orgs: dict[int] = {}

        for org in state['organizations']:
            if isinstance(org, dict):
                org_id = org.get('id')
                if org_id is not None:
                    orgs[org_id] = org

        for e in state['events']:
            e_id = e.get('id')
            if e_id is None:
                continue
            info_url[f"https://api-tienda.madrid-destino.com/public_api/events/{e_id}/info"] = e_id
            org = orgs.get(e['organization_id'])
            if org:
                soup_url[MadridDestino.URL+'/'+org['slug']+'/'+e['slug']] = e_id

        info: dict[int, dict] = self.__data_getter.get_from_url_id(
            info_url
        )

        soup: dict[int, SoupInfo] = self.__soup_getter.get_from_url_id(
            soup_url
        )

        return Data(
            state=state,
            info=info,
            soup=soup
        )

    def fix_sessions(self, events: tuple[Event]):
        ban_url: set[str] = set()

        def _iter_session(evs: tuple[Event]):
            for e in evs:
                for s in e.sessions:
                    if s.url in ban_url:
                        continue
                    if get_domain(s.url) == "tienda.madrid-destino.com":
                        id_session = s.url.rsplit("/", 1)[-1]
                        if id_session.isdecimal():
                            _id_ = int(id_session)
                            yield _id_, s

        session_url: dict[str, int] = {}
        for _id_, s in _iter_session(events):
            state_event = self.__get_event_info_from_session(_id_) or {}
            freeCapacity = state_event.get('freeCapacity')
            if freeCapacity == 0:
                ban_url.add(s.url)
                logger.debug(f"FULL session freeCapacity={freeCapacity} {s.url}")
                continue
            session_url[f"https://api-tienda.madrid-destino.com/public_api/sessions/{_id_}"] = _id_

        url_session: set[str] = set()
        sess_seats: dict[int, dict[str, int]] = self.__info_session_getter.get_from_url_id(
            session_url
        )
        for _id_, s in _iter_session(events):
            all_ok_seats = self.__get_all_ok_seats(sess_seats, _id_)
            if all_ok_seats is not None and len(all_ok_seats[1]) == 0:
                logger.debug(f"FULL session seats={all_ok_seats[0]} {s.url}")
                ban_url.add(s.url)
                continue
            url_session.add(s.url)

        url_to_map: dict[str, str] = self.__map_getter.get(*url_session)
        evs: set[Event] = set()
        for e in events:
            ss: list[Session] = []
            for s in e.sessions:
                if s.url in ban_url:
                    continue
                new_url = url_to_map.get(s.url)
                if new_url:
                    s = s._replace(url=new_url)
                ss.append(s)
            if tuple(ss) != e.sessions:
                e = e.merge(sessions=tuple(ss))
            evs.add(e)

        return tuple(sorted(evs))

    def __get_event_info_from_session(self, id_session: int):
        for e in self.data.state['events']:
            soup = self.data.soup.get(e['id'])
            if soup and soup.session:
                vls = self.__get_session_from_soup(soup.session).values()
                if id_session in vls:
                    return e

    @HashCache("rec/madriddestino/state/{}.json")
    def get_state_from_url(self, url: str) -> Dict:
        with Driver(browser="firefox") as f:
            f.get(url)
            f.wait_ready()
            js = f.execute_script(
                "return JSON.stringify(window.__NUXT__.state)")
            obj = json.loads(js)
            if not isinstance(obj, dict) or obj.get("errorApi") is True:
                raise ValueError(obj)
            for k, v in list(obj.items()):
                if v in (None, [], '', {}):
                    del obj[k]
            return obj

    @cached_property
    def data(self):
        return self.__get_data()

    #@Cache("rec/madriddestino/session/{}.json")
    #def get_info_session(self, id):
    #    url = f"https://api-tienda.madrid-destino.com/public_api/sessions/{id}"
    #    logger.debug(url)
    #    data = S.get(url).json()['data']
    #    return data

    @staticmethod
    def mk_id(id: int) -> int:
        return f"md{id}"

    def _get_events(self):
        events: Set[Event] = set()
        for e in self.data.state['events']:
            org = self.__find("organizations", e['organization_id'])
            if org is None:
                continue
            #logger.debug("event.id="+str(e['id']))
            info = self.data.info.get(e['id']) or {}
            soup = self.data.soup.get(e['id'])
            url = MadridDestino.URL+'/'+org['slug']+'/'+e['slug']
            id = MadridDestino.mk_id(e['id'])
            more = info.get('webSource') or (soup.more if soup else None)
            durt = info.get('duration')
            category = self.__find_category(url, id, e, info, more, soup)
            place = self.__find_place(e, soup)
            if place:
                place = place.normalize()
            ev = Event(
                id=id,
                url=url,
                name=e['title'],
                img=_get_str(e['featuredImage'], 'url', 'card', 'cardSrcset', 'thumbnail'),
                price=e['highestPrice'],
                duration=durt if durt is not None else 60,
                category=category,
                place=place,
                sessions=self.__find_sessions(url, e, soup.session if soup else tuple()),
                more=None if more in KO_MORE else more,
                cycle=self.__find_cycle(category, e, info, soup),
                description=MD.convert(info.get('description'))
            )
            ev = self.__complete(ev, info)
            events.add(ev)
        return tuple(sorted(events))

    def __complete(self, ev: Event, info: dict):
        ori_more = ev.more or ''
        if all(s.url for s in ev.sessions) and get_domain(ev.more) in (
            None,
            'cinetecamadrid.com',
            'teatroespanol.es',
            'condeduquemadrid.es',
            '21distritos.es',
            'teatrocircoprice.es',
            'nave10matadero.es',
            'centrodanzamatadero.es',
            'mataderomadrid.org',
            'intermediae.es',
            'medialab-matadero.es',
            'centrocentro.org',
            'serreria-belga.es',
        ):
            ev = ev.merge(url=ev.more, more=None)
        if re_or(ev.name, r"Ensayos gr[aá]ficos", flags=re.I) and ev.place == Places.CONDE_DUQUE.value and len(ev.sessions) == 1:
            dt = ev.sessions[0].date.split()[0]
            if dt == "2026-10-23":
                return ev.merge(name="Hierba, de Keum Suk Gendry-Kim", more="http://gestiona3.madrid.org/biblio_publicas/cgi-bin/abnetopac?TITN=2016027")
            if dt == "2026-11-27":
                return ev.merge(name="El piano oriental, de Zeina Abichared", more="http://gestiona3.madrid.org/biblio_publicas/cgi-bin/abnetopac?TITN=1542781")
            if dt == "2027-01-29":
                return ev.merge(name="El arte de volar, de Altarriba y Kim", more="http://gestiona3.madrid.org/biblio_publicas/cgi-bin/abnetopac?TITN=2098483")
            if dt == "2027-02-26":
                return ev.merge(name="La fábrica de papel, de Marta Kaiser", more="http://gestiona3.madrid.org/biblio_publicas/cgi-bin/abnetopac?TITN=2256880")
            if dt == "2027-03-26":
                return ev.merge(name="La grieta, de Guillermo Abril y Carlos Spottorno", more="http://gestiona3.madrid.org/biblio_publicas/cgi-bin/abnetopac?TITN=1490417")
            if dt == "2027-04-30":
                return ev.merge(name="Los surcos del azar, de Paco Roca", more="http://gestiona3.madrid.org/biblio_publicas/cgi-bin/abnetopac?TITN=1832800")
            if dt == "2027-05-28":
                return ev.merge(name="Los grandes espacios, de Catherine Meurisse", more="http://gestiona3.madrid.org/biblio_publicas/cgi-bin/abnetopac?TITN=1950706")
            if dt == "2027-06-25":
                return ev.merge(name="Samuel & Beckett, de Jorge Carrión y Javier Olivares", more="http://gestiona3.madrid.org/biblio_publicas/cgi-bin/abnetopac?TITN=2156645")
        ev = ev.fix_type()
        if not isinstance(ev, Cinema):
            return ev
        if ori_more and ori_more.startswith("https://www.cinetecamadrid.com/programacion/"):
            soup = WEB.get_cached_soup(ori_more)
            director: list[str] = []
            isVarios = False
            dir_txt = get_text(soup.select_one("div.field--name-field-director")) or ''
            for d in map(str.strip, re.split(r", ", dir_txt)):
                if not d or d in director:
                    continue
                if re_or(
                    d,
                    'Vari[oa].*director[eaox@]s?',
                    'Vari[oa].*autor[eaox@]s?',
                    flags=re.I
                ):
                    isVarios = True
                    continue
                director.append(d)
            desc = MD.convert(soup.select_one('div.wrap-desc'))
            year = get_text(soup.select_one("div.field--name-field-ano-filmacion"))
            ev = ev.merge(
                director=tuple(director),
                year=int(year) if year and year.isdecimal() else None
            )
            minutes = tuple(map(int, re.findall(r"(\d+)['’]", desc or '')))
            shorts = tuple(i for i in minutes if i < 30)
            if not ev.cycle and len(shorts) > 2 or (len(shorts) > 1 and (isVarios or not director)):
                ev = ev.merge(cycle="Cortometrajes")
        if not ev.director:
            director: list[str] = []
            for d in map(
                str.strip,
                re.findall(
                    r"\b[Dd]irigida por( [A-Z][a-z]+(?: [A-Z][a-z]+))",
                    info.get('description') or ''
                )
            ):
                if d and d not in director:
                    director.append(d)
            ev = ev.merge(
                director=tuple(director)
            )
        return ev

    def __find_space_id(self, e: Dict):
        space_id = set()
        for s in e['rooms']:
            space_id.add(s.get('space_id'))
        for s in e.get('spaces', []):
            space_id.add(s.get('id'))
        space_id.discard(None)
        if len(space_id) == 0:
            raise FieldNotFound("place", e['id'])
        if len(space_id) > 1:
            address: Set[str] = set()
            for i in space_id:
                addr = plain_text(
                    (self.__find("spaces", i) or {}).get('address')
                )
                if addr:
                    address.add(addr)
            if len(address) != 1:
                raise FieldUnknown(MadridDestino.URL, "place", f"{e['id']}: " + ", ".join(
                    map(str, sorted(space_id))
                ))
        s_id = sorted(space_id).pop()
        space = self.__find("spaces", s_id)
        plc_name = (space or {}).get('name')
        plc_address = (space or {}).get('address')
        if (plc_name, plc_address) == (None, None):
            raise FieldUnknown(MadridDestino.URL, "place", f"space_id={s_id} space={space}")
        return space

    def __safe_find_space_id(self, e: Dict):
        try:
            return self.__find_space_id(e)
        except FieldUnknown as ex:
            logger.critical(str(ex))
        return None

    def __find_place(self, e: Dict, soup: SoupInfo | None):
        space = self.__safe_find_space_id(e)
        if space is not None:
            plc_name = (space or {}).get('name')
            plc_address = (space or {}).get('address')
            return Place(
                name=re.sub(r"\s+Madrid$", "", (plc_name or plc_address)),
                address=(plc_address or plc_name)
            )
        if soup and soup.room:
            return Place(
                name=soup.room[0],
                address=soup.room[0]
            )
        return Place(
            name="¿?",
            address="¿?"
        )

    def __find_sessions(self, source: str, e: Dict, soup: tuple[SoupSession, ...]):
        id_session = self.__get_session_from_soup(soup)
        sessions: Set[Session] = set()
        for s in e['uAvailableDates']:
            dt = timestamp_to_date(s)
            _id_ = id_session.get(dt)
            url = f"{source}/{_id_}" if _id_ else None
            sessions.add(Session(
                date=dt,
                url=url
            ))
        return tuple(sorted(sessions, key=lambda s: s.date))

    def __get_all_ok_seats(self, data_seats: dict[str, dict[str, int]], id_session: int):
        if id_session not in data_seats:
            return None
        zones = set(
            k for k, v in data_seats[id_session].items() if v > 0
        )
        ok_zones = zones.difference({
            "PMR",
            "Discapacidad",
            "Acompañante PMR",
        })
        for z in list(ok_zones):
            if re_or(
                z,
                "visibilidad reducida",
                "visibilidad limitada",
                flags=re.I
            ): 
                ok_zones.remove(z)
        return tuple(sorted(zones)), tuple(sorted(ok_zones))

    def __get_session_from_soup(self, soup: tuple[SoupSession, ...]):
        id_data: dict[str, int] = dict()
        if soup is None:
            return id_data
        data: dict[str, set[int]] = defaultdict(set)
        for s in soup:
            dt = s.sessionStart[:16]
            data[dt].add(s.id)
        for dt, ids in data.items():
            if len(ids) == 1:
                id_data[dt] = ids.pop()
        return id_data

    @cache
    def __find(self, k: str, id: int):
        for i in self.data.state[k]:
            if isinstance(i, dict) and i.get('id') == id:
                return i
        logger.warning(str(FieldNotFound(f"{k}.id={id}", self.data.state[k])))

    def __find_cycle(self, category: Category, e: Dict, info: Dict, soupInfo: SoupInfo):
        psub = plain_text(e.get('subtitle')) or ''
        pt = plain_text(e['title']) or ''
        desc = info.get('description') or ''
        if soupInfo:
            if soupInfo.has_tag("animario"):
                return "Animario"
            if soupInfo.has_tag(r"FESTIVAL M[AÁ]RGENES"):
                return "Margenes"
        if re_or(
            f"{pt} {psub} {desc}",
            r"Piano[\-\s]*City",
            flags=re.I
        ):
            return "Piano City"
        if category == Category.CINEMA and re_or(
            f"{pt} {psub}",
            r"CIMA en corto",
            r"Cortometrajes de",
            r"Sesi[óo]n de cortometrajes",
            flags=re.I
        ):
            return "Cortometrajes"
        if category == Category.CINEMA and re_or(
            f"{pt} {psub}",
            r"Teleñecos",
            r"Muppets",
            flags=re.I
        ):
            return "Teleñecos"
        if category == Category.WORKSHOP and re_or(
            f"{pt} {psub}",
            r"Ganchillo (intermedio|iniciaci[oó]n|avanzado)",
            r"a todo gancho",
            r"Dos agujas, mil historias",
            flags=re.I
        ):
            return "Ganchillo"

    def __find_category(self, url: str, id: str, e: Dict, info: Dict, more: str | None, soupInfo: SoupInfo | None):
        cats: Set[str] = set()
        eventCategories = e.get('eventCategories') or []
        for c in self.data.state['categories']:
            if c['id'] in eventCategories:
                cats.add(c['label'])
            for ch in c.get('children', []):
                if ch['id'] in eventCategories:
                    cats.add(ch['label'])
                    cats.add(c['label'])
        for c in list(cats):
            if " / " in c:
                cats = cats.union(c.split(" / "))
        cats = set(plain_text(c.lower()) for c in cats)

        def is_cat(*args):
            ok = cats.intersection((plain_text(a).lower() for a in args))
            return len(ok) > 0

        def has_tag(*args: str):
            return soupInfo and soupInfo.has_tag(*args)

        psub = plain_text(e.get('subtitle'))
        pt = plain_text(e['title'])
        desc = info.get('description') or ''
        for k, v in {
            'ó': '&oacute;',
            'é': '&eacute;'
        }.items():
            desc = desc.replace(v, k)

        is_cine = is_cat('cine') or re_or(
            f"{pt} {psub}",
            r"proyecci[óo]n de cortometrajes?",
            r"Sesi[oó]n de cortometrajes",
            flags=re.I
        ) or re_or(
            desc,
            r"cine experimental",
            flags=re.I
        )

        if "/espacio-abierto-quinta-de-los-molinos/" in url:
            return Category.CHILDISH

        if re_or(
            psub,
            r"Bailas,? baby",
            flags=re.I
        ):
            return Category.CHILDISH
        if re_or(
            pt,
            r"ARTE EN FAMILIA",
            r"Taller para familias",
            r"taller(es)?.*? 1?\d [ay] 1?\d años?",
            r"Baby Romo",
            flags=re.I
        ):
            return Category.CHILDISH
        audience = plain_text(info.get('audience'))
        if not is_cine and re_or(
            audience,
            r"para peques",
            r"solo niñ[oax@]s",
            "especialmente recomendada para la infancia",
            "peques menores de",
            "dirigido a peques",
            r"de [0-9][\-a\s]+([0-9]|1[0-2]) años",
            r"Desde \d+ años,? sin acompañante",
            r"familiar\.? Desde \d+ años,? (con|sin) acompañante",
            r"De \d+ meses a \d años",
            r"A partir de \d+ meses",
            r"familiar desde \d años",
            r"^Niñ[oa]s y niñ[oa]s",
            flags=re.I
        ):
            return Category.CHILDISH
        if not is_cine and re_or(
            audience,
            r"(de|entre) [12]?\d[\-ay\s]+([12]?\d|30) años",
            r"solo si tienes entre ?[12]?\d y ([12]?\d|30) años",
        ):
            return Category.YOUTH

        if re_or(
            e['title'],
            r"Gala de clausura\b.*\bFCM-PNR",
            flags=re.I
        ):
            return Category.NO_EVENT

        if re_or(
            f"{pt} {psub}",
            r"teatro de titeres",
            flags=re.I
        ):
            return Category.PUPPETRY

        is_para_todos = audience is None or re_or(
            audience,
            "todos los publicos",
            "de 6 a 99 años",
            "no recomendada para menores de",
        )

        if re_or(
            pt,
            "[eE]nsayos gr[aá]ficos"
        ):
            return Category.READING_CLUB
        if re_or(
            e['title'],
            r"^RUTA\s*/",
            flags=re.I
        ):
            return Category.VISIT
        if re_or(
            e['title'],
            r"Presentaci[oó]n del libro",
            flags=re.I
        ):
            return find_book_category(e['title'], desc, Category.LITERATURE)

        if re_or(pt, "Visitas Faro de Moncloa", r"Mirador Madrid[\s\-]+As[oó]mate a Madrid", flags=re.I):
            return Category.VIEW_POINT
        if re_or(
            pt,
            r"MI PRIMER FESTIVAL DE CINE",
            "taller infantil",
            "concierto matinal familiar",
            "canciones de cuna",
            r"Dirigido a padres y alumnos",
            ("Fanzine sonoro", ("familiar", "adolescente")),
            flags=re.I
        ) or re_or(
            desc,
            r"para beb[eé]s y primera infancia",
            r"para p[uú]blico infantil",
            r"trabajando juntos, en familia",
            flags=re.I
        ):
            return Category.CHILDISH
        if not is_cine and is_cat("en familia", "infantil"):
            return Category.CHILDISH
        if re_or(pt, "sesion adolescente"):
            return Category.YOUTH
        if not is_para_todos and is_cat("mayores"):
            return Category.SENIORS

        if is_cat("online"):
            return Category.ONLINE
        if is_cat("visitas"):
            return Category.VISIT
        if is_cat("títeres"):
            return Category.PUPPETRY
        if is_cat("circo"):
            return Category.CIRCUS
        if is_cat("taller", "curso", "formacion"):
            return Category.WORKSHOP
        if is_cine:
            return Category.CINEMA
        if is_cat("danza"):
            return Category.DANCE
        if is_cat("concierto"):
            return Category.MUSIC

        if re_or(
            pt,
            "ballet del gran teatro",
            r"NEON DANCE",
            flags=re.I
        ):
            return Category.DANCE

        if re_or(
            pt,
            "visitas dialogadas",
            "guided conversations",
            "el madrid de concha velasco",
        ):
            return Category.VISIT

        if re_or(
            pt,
            "^taller",
            r"Ganchillo (intermedio|iniciaci[oó]n|avanzado)",
            r"a todo gancho",
            flags=re.I
        ):
            return Category.WORKSHOP

        if is_cat("teatro", "teatro de objetos", "performance"):
            return Category.THEATER
        if is_cat("conferencia", "masterclass"):
            return Category.CONFERENCE
        if is_cat("música", "jazz", "arte sonoro"):
            return Category.MUSIC
        if re_or(pt, 'musica', "concierto de cine"):
            return Category.MUSIC
        if re_or(pt, "visitas"):
            return Category.VISIT
        if is_cat("letras"):
            return Category.CONFERENCE
        if is_cat("juvenil"):
            return Category.YOUTH

        if re_or(pt, "parking", flags=re.I):
            return Category.NO_EVENT
        if re_or(
            pt,
            r"Charlas con altura",
            r"^cima conversa",
            r"^masterclass",
            r"una conversacion (con|sobre)",
            r"velada( sorpresa)? (con|sobre)",
            flags=re.I
        ) or re_or(
            psub,
            r"di[aá]logo con creadores foto-libros",
            r"una conversaci[óo]n (con|sobre)",
            flags=re.I
        ):
            return Category.CONFERENCE
        if re_or(
            psub,
            r"^(Un )?Taller (de|sobre|practico)",
            flags=re.I
        ) or re_or(audience, "Taller", flags=re.I):
            return Category.WORKSHOP
        if re_or(
            psub,
            "Baychimo Teatro",
            "performance",
            r"els joglars",
            r"texto y direcci[óo]n de",
            r"jornada de teatro",
            flags=re.I
        ):
            return Category.THEATER
        if re_or(
            pt,
            "belen del ayuntamiento",
            r"VORTEX\b.*\bEXPERIENCIAS? DE REALIDAD VIRTUAL",
            flags=re.I
        ):
            return Category.EXPO
        if re_or(
            desc,
            r"taller(es)? de",
            r"este taller",
            flags=re.I
        ):
            return Category.WORKSHOP
        if re_or(
            pt,
            r"^conciertos?",
            r"conciertos? de",
            r"banda sinf[oó]nica",
            r"orquesta y coro",
            r"piano ?city",
            ("concierto", r"l e v"),
            flags=re.I
        ) or re_or(
            psub,
            r"el pianista",
            r"pop-folk-funk",
            "jazzmadrid",
            "inverfest",
            "ibermusica",
            "su nuevo disco",
            "soundset",
            "Distritos cantan",
            flags=re.I
        ) or re_or(
            desc,
            r"no es solo un concierto",
            r"m[áa]s que un concierto",
            flags=re.I
        ):
            return Category.MUSIC
        if re_or(
            desc,
            "Los Absurdos Teatro",
            "teatro de sombras",
            "teatro inmersivo",
            "Un taller de experimentaci[oó]n",
            "Un taller de reflexi[oó]n",
            ("[eE]n esta actividad exploraremos", "con diversos materiales"),
            flags=re.I
        ) or re_or(
            psub,
            r"teatro cl[áa]sico",
            r"direcci[óo]n de escena",
            r"direcci[oó]n escenica",
            flags=re.I
        ):
            return Category.THEATER
        if re_or(
            desc,
            r"Mesa redonda",
            r"Presenta y modera",
            r"Reflexionaremos sobre",
            r"Catedr[aá]tic[ao] de la Universidad",
            r"Profesora? Titular en",
            r"Hablaremos sobre ella",
            r"En esta conferencia",
            r"una conferencia sobre",
            r"Vamos a hablar de",
            r"En esta conversaci[oó]n contaremos",
            r"doctora? en Biolog[ií]a por la Universidad",
            r"divulgador(es)? cient[ií]ficos?",
            r"investigadora? Cient[ií]fic[ao] en el Centro Nacional",
            r"doctora? en Computaci[óo]n",
            r"biólog[oa] y científic[oa]",
            flags=re.I
        ) or re_or(
            psub,
            r"conferencia escenica",
            flags=re.I
        ):
            return Category.CONFERENCE

        if is_cat("pintura", "ilustración", "fotografía", "exposición"):
            for r in e.get('rooms', []):
                if re_or(r.get('name'), 'Sal[oó]n de actos', flags=re.I):
                    return Category.CONFERENCE
            return Category.EXPO

        if is_cat("audiovisual"):
            return Category.CINEMA

        if "/madrid-film-office/" in url:
            return Category.CINEMA

        ct = self.__find_category_from_more(more, desc)
        if ct is not None:
            return ct

        for k, v in {
            '/cineteca/': Category.CINEMA, 
            '/conde-duque/': Category.CONFERENCE
        }.items():
            if k in url:
                return v
        rooms = tuple(map(str.lower, soupInfo.room)) if soupInfo else ()
        if "teatro de titeres" in rooms:
            return Category.PUPPETRY

        logger.critical(str(CategoryUnknown(url, f"{pt} - {psub} - {audience}: " + ", ".join(sorted(cats)))))
        return Category.UNKNOWN

    def __find_category_from_more(self, more: str, desc: str):
        if more is None:
            return None
        dom = get_domain(more)
        if dom in ("teatrotiteresretiro.es", ):
            return Category.PUPPETRY
        if dom in ("madridfilmoffice.com", ):
            return Category.CINEMA
        if dom in ("teatroespanol.es", "teatrofernangomez.es"):
            return Category.THEATER
        if dom in ("centrodanzamatadero.es", ):
            return Category.DANCE
        if dom in ("festivaldejazzmadrid.com", ):
            return Category.MUSIC
        if more.startswith("https://www.condeduquemadrid.es/actividades/"):
            return Category.CONFERENCE
        if more.startswith("https://www.cinetecamadrid.com/programacion/"):
            return self.__find_cineteca_category(more, desc)
        if more.startswith("https://www.nave10matadero.es/actividades/"):
            return self.__find_nave10_category(more)
        if more.startswith("https://www.teatrocircoprice.es/programacion/"):
            return self.__find_price_category(more)
        if more.startswith("https://www.centrocentro.org/"):
            return self.__find_centro_category(more)

    def __find_cineteca_category(self, more: str, desc: str):
        soup = WEB.get_cached_soup(more)
        fCat = get_text(soup.select_one("span.fCategory a[hreflang='es']"))
        if re_or(
            fCat,
            r"RELATOS DEL RUIDO",
            flags=re.I
        ):
            return Category.MUSIC
        if re_or(
            fCat,
            r"ESTRENOS",
            r"CINEZETA: J[OÓ]VENES PROGRAMANDO",
            flags=re.I
        ):
            return Category.CINEMA
        ciclo = get_text(soup.select_one("div.field-name-dynamic-token-fieldnode-ciclo-copia a"))
        if re_or(
            ciclo,
            r"ECAM FORUM",
            flags=re.I
        ):
            return Category.CONFERENCE
        if re_or(
            ciclo,
            r"VERANO EN JAP[OÓ]N",
            r"LA NOCHE Z",
            r"RETROSPECTIVA MASAO ADACHI",
            flags=re.I
        ):
            return Category.CINEMA
        director = get_text(soup.select_one("div.field--name-field-director"))
        year = get_text(soup.select_one("div.field--name-field-ano-filmacion"))
        minutes = tuple(map(int, re.findall(r"(\d+)['’]", desc or '')))
        if re_or(director, r"vari[oa]s", flags=re.I) or (director and (year or len(minutes))):
            return Category.CINEMA
        return Category.CINEMA

    def __find_nave10_category(self, url: str):
        data = self.__get_nave10_categories()
        cats = data.get(url)
        if not cats:
            return
        if "música" in cats:
            return Category.MUSIC
        if "taller" in cats:
            return Category.WORKSHOP
        for c in cats:
            if re_or(
                c,
                "teatro"
            ):
                return Category.THEATER
            if re_or(
                c,
                "conferencia"
            ):
                return Category.CONFERENCE

    @cache
    def __get_nave10_categories(self):
        data: dict[str, tuple[str, ...]] = {}
        size = -1
        page = -1
        while len(data) > size:
            size = len(data)
            page += 1
            soup = WEB.get_cached_soup(f"https://www.nave10matadero.es/programacion?page={page}")
            for d in soup.select("div.views-row"):
                a = d.select_one("a.field-group-link")
                if a is None:
                    continue
                href = a.attrs.get("href")
                if not href:
                    continue
                cats: list[str] = []
                for c in map(get_text, d.select(".field--name-field-category .field__item")):
                    if c is None:
                        continue
                    c = c.lower()
                    if c not in cats:
                        cats.append(c)
                data[href] = tuple(cats)
        return data

    def __find_price_category(self, url: str):
        data = self.__get_price_categories()
        cats = data.get(url)
        if not cats:
            return
        if "cine" in cats:
            return Category.CINEMA
        if "magia" in cats:
            return Category.MAGIC
        if "música" in cats:
            return Category.MUSIC
        if "circo" in cats:
            return Category.CIRCUS
        if "humor" in cats:
            return Category.THEATER
        for c in cats:
            if re_or(
                c,
                "taller en familia"
            ):
                return Category.CHILDISH

    @cache
    def __get_price_categories(self):
        tags: dict[str, str] = {}
        soup = WEB.get_cached_soup("https://www.teatrocircoprice.es/programacion")
        for tag in soup.select("select[name='field_tags'] option"):
            k = tag.attrs.get("value")
            v = get_text(tag)
            if k and k.isdecimal() and v:
                v = v.lower()
                tags[k] = v
        data: dict[str, list[str]] = defaultdict(set)
        for k, v in tags.items():
            soup = WEB.get_cached_soup(f"https://www.teatrocircoprice.es/programacion?field_tags={k}")
            for d in soup.select("div.views-row div.group-info-dates"):
                a = d.select_one("h3 > a")
                if not a:
                    continue
                href = a.attrs.get("href")
                if not href:
                    continue
                data[href].add(v)
                subtitle = get_text(d.select_one("div.field-name-field-subtitle > span"))
                if subtitle:
                    data[href].add(subtitle.lower())
        return {k: tuple(sorted(v)) for k, v in data.items() if v}

    def __find_centro_category(self, url: str):
        if url.startswith("https://www.centrocentro.org/musica/"):
            return Category.MUSIC
        if url.startswith("https://www.centrocentro.org/exposicion/"):
            return Category.EXPO
        data = self.__get_centro_categories()
        cats = data.get(url)
        if not cats:
            return
        if "exposición" in cats:
            return Category.EXPO
        if "música" in cats:
            return Category.MUSIC
        for c in cats:
            if re_or(c, "taller(es)?"):
                return Category.WORKSHOP
            if re_or(c, "microescena"):
                return Category.THEATER

    @cache
    def __get_centro_categories(self):
        data: dict[str, tuple[str, ...]] = {}
        size = -1
        page = -1
        while len(data) > size:
            size = len(data)
            page += 1
            soup = WEB.get_cached_soup(f"https://www.centrocentro.org/?page={page}")
            for d in soup.select("div.views-row"):
                a = d.select_one("h4.item_h a")
                if a is None:
                    continue
                href = a.attrs.get("href")
                if not href:
                    continue
                cats: list[str] = []
                for c in map(get_text, d.select("div.group-categorias a, div.item_h a")):
                    if c is None:
                        continue
                    c = c.lower()
                    if c not in cats:
                        cats.append(c)
                data[href] = tuple(cats)
        return data


if __name__ == "__main__":
    from core.log import config_log
    config_log("log/madriddestino.log", log_level=logging.INFO)
    evs = MadridDestino().get_events()
    #print(evs)
