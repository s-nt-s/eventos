from core.web import Web, get_text
from typing import Set, Dict, List
from functools import cached_property, cache
import logging
from core.event import Event, Session, Category, FieldNotFound, CategoryUnknown, find_book_category
from core.place import Places
import re
from bs4 import Tag
from datetime import datetime
from core.util import plain_text, re_or, re_and, find_euros
import json
from core.md import MD
import pytz
from portal.base import Base


logger = logging.getLogger(__name__)
NOW = datetime.now(tz=pytz.timezone('Europe/Madrid'))


class CasaAmerica(Base):
    URL = "https://www.casamerica.es/agenda"

    def __init__(self, refer=None, verify=True, cache: str | bool = True):
        super().__init__(cache=cache),
        self.__w = Web(refer, verify)
        self.__w.s.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/123.0.0.0 Safari/537.36"
            ),
            "Accept": (
                "text/html,application/xhtml+xml,application/xml;"
                "q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8"
            ),
            "Accept-Language": "es-ES,es;q=0.9,en;q=0.8",
            "Accept-Encoding": "gzip, deflate",
            "Connection": "keep-alive",
            "Upgrade-Insecure-Requests": "1"
        })

    def get(self, url, auth=None, parser="lxml", **kwargs):
        if url == self.__w.url:
            return self.__w.soup
        logger.debug(url)
        return self.__w.get(url, auth, parser, **kwargs)

    @cached_property
    def calendar(self):
        urls: List[str] = []
        url = CasaAmerica.URL + "/" + NOW.strftime("%Y%m")
        while url:
            self.get(url)
            if self.__w.soup.select_one("div.view-grouping h2.dia") is None:
                return tuple(urls)
            if url not in urls:
                urls.append(url)
            url = None
            cal = self.__w.soup.select_one('nav.paginador-agenda a.page-link[rel="next"]')
            if cal is not None:
                url = cal.attrs["href"]
        return tuple(urls)

    def _get_events(self):
        events: Set[Event] = set()
        for url in self.calendar:
            events = events.union(self.__url_to_events(url))
        evs = self.__clean_events(events)
        return evs

    def __clean_events(self, all_events: Set[Event]):
        if None in all_events:
            all_events.remove(None)
        data: Dict[str, Set[Event]] = {}
        for e in all_events:
            if e.name not in data:
                data[e.name] = set()
            data[e.name].add(e)
        vnts: Set[Event] = set()
        for arr in map(sorted, data.values()):
            if len(arr) == 1:
                vnts.add(arr[0])
                continue
            sessions: Set[Session] = set()
            for e in arr:
                for s in e.sessions:
                    sessions.add(s.merge(url=(s.url or e.url)))
            vnts.add(e.merge(sessions=tuple(sorted(sessions))))
        events: Set[Event] = set()
        for e in vnts:
            surl = set(s.url for s in e.sessions if s.url)
            if len(surl) > 0:
                if len(surl) > 1:
                    e = e.merge(url='')
                else:
                    e = e.merge(
                        url=surl.pop(),
                        sessions=tuple(sorted(s.merge(url=None) for s in e.sessions))
                    )
            events.add(e)
        return tuple(sorted(events))

    def __url_to_events(self, url: str):
        self.get(url)
        date = None
        ym = url.rstrip("/").split("/")[-1]
        y = int(ym[:4])
        m = int(ym[4:])
        now = NOW.strftime("%Y-%m-%d")
        for n in self.__w.soup.select("div.view-content h2.dia, div.view-content li.row"):
            cat = get_text(n)
            if cat is None:
                continue
            if n.name == "h2":
                d = int(cat.split()[0])
                date = f"{y}-{m:02d}-{d:02d}"
                continue
            if date < now:
                continue
            ev = self.__div_to_event(date, n, url)
            if ev:
                yield ev

    def __div_to_event(self, date: str, info: Tag, source: str):
        h = info.find("p", string=re.compile(r"^\s*Horario\s*:\s+\d\d:\d\d\s*$"))
        if h is None:
            #logger.warning(str(FieldNotFound("p[text=Horario: HH:MM]", source)))
            return None
        a = info.select_one("h3.titulo a")
        if a is None:
            raise FieldNotFound("h3.titulo", self.__w.url)
        hm = get_text(h).split()[-1]
        url = a.attrs["href"]

        ev = self.__url_to_event(url)
        if ev is None:
            return None

        return ev.merge(
            name=get_text(a),
            sessions=(Session(
                url=url,
                date=date+" "+hm
            ),)
        )

    @cache
    def __url_to_event(self, url):
        self.get(url)
        if self.__is_block():
            return None
        js = self.__find_json()
        content = "\n".join(filter(lambda x: x is not None, map(MD.convert, self.__w.soup.select("div.contenido p"))))
        category = self.__find_category(content)
        return Event(
            id="am"+js['path']['currentPath'].split("/")[-1],
            url=url,
            name=None,
            img=self.__find_img(),
            price=self.__find_price(),
            category=category,
            duration=self.__find_duration(category, content),
            sessions=None,
            place=Places.CASA_AMERICA.value,
            cycle=self.__find_cycle(content)
        )

    def __find_cycle(self, content: str):
        if re_or(
            content,
            "Festival Centroam[eé]rica Cuenta"
        ):
            return "Festival Centroamérica Cuenta"

    def __is_block(self):
        cat = plain_text(self.__w.soup.find("title"))
        if cat is None:
            raise FieldNotFound("title", self.__w.url)
        if cat.lower().startswith("acceso denegado"):
            logger.warning("ACCESS DENIED "+self.__w.url)
            return True
        return False

    def __find_img(self):
        return self.__w.select_one("figure.imagen img").attrs["src"]

    def __find_json(self):
        js = get_text(self.__w.select_one('script[type="application/json"]'))
        return json.loads(js)

    def __find_price(self):
        prices = set()
        for p in map(get_text, self.__w.soup.select("article p")):
            if p is None:
                continue
            if re_or(
                p,
                "Entrada con inscripci[oó]n aqu[ií]",
                "Entrada libre hasta completar aforo",
                "Entrada libre previo registro aqu[íi]",
                "Entrada libre hasta completar aforo",
                "Entrada con inscripci[óo]n",
                flags=re.I
            ):
                prices.add(0)
            if not re_or(
                p,
                "general",
                flags=re.I
            ):
                continue
            prices.add(find_euros(p))
        prices.discard(None)
        if len(prices) == 0:
            logger.warning(f"NOT FOUND price {self.__w.url}")
            return 0
        return max(prices)

    def __find_duration(self, category: Category, content: str):
        durations = set()
        for p in map(get_text, self.__w.soup.select("article p")):
            for d in map(int, re.findall(r"(\d+)['’]", p or '')):
                if d < (60*5):
                    durations.add(d)
        if len(durations) > 0:
            return sum(durations)
        if re.search(r"1 hora y 20 minutos", content, re.I):
            return 80
        if re.search(r"lunes a viernes de 11.00 a 19.30. sábados de 11.00 a 15.00", content, re.I):
            return (60*8)+30
        if re.search(r"19.00 a 21.00", content, re.I):
            return 2*60
        if re.search(r"9.30 a 18.30", content, re.I):
            return 9*60
        if re.search(r"de 11:00 a 19:00", content, re.I):
            return 8*60
        if category in (Category.CONFERENCE, ):
            return 60
        logger.warning(str(FieldNotFound("duration", self.__w.url)))
        return 0

    def __find_category(self, content: str):
        cat = plain_text(self.__w.select_one("h1.tematica span.field")).lower()
        tit = plain_text(self.__w.select_one("h1.titulo span.field")).lower()
        aut = plain_text(self.__w.soup.select_one("h2.autor"))
        if cat == "infantil":
            return Category.CHILDISH
        if re_or(aut, "Ciclo Am[eé]rica Vota", flags=re.I):
            return Category.INSTITUTIONAL_POLICY
        if re_or(
            tit,
            r"Rumbo a las urnas",
            r"Presidenciales de",
            r"el nacimiento de los EE[\.\s]*UU[\.\s]*",
            r"sistema pol[ií]tico paraguayo",
            r"250 aniversario de los",
            r"aniversario de los EE[\.\s]*UU[\.\s]*",
            flags=re.I
        ):
            return Category.INSTITUTIONAL_POLICY
        if re_and(
            content,
            r"Presentaci[óo]n del libro de poes[íi]a",
            flags=re.I
        ):
            return Category.POETRY
        if re_or(
            tit,
            r"premios?\b.*\b20\d{2}",
            r"Premios Archiletras",
            r"Bar[oó]metro Empresarial",
            r"Gala (del|de los) Premios?",
            r"D[ií]a Mundial de la Lengua Portuguesa",
            "Premio Princesa de Girona",
            r"Premio al M[eé]rito Escolar",
            flags=re.I
        ):
            return Category.NO_EVENT
        if re_or(
            tit,
            r"Santo Hermano Pedro",
            flags=re.I
        ):
            return Category.RELIGION

        tit_content = f"{tit or ''} {content or ''}".strip()
        if re_or(
            tit_content,
            r"presentaci[óo]n (del )?libro",
            r"presentaci[oó]n\b.*monogr[áa]fico",
            flags=re.I
        ):
            return find_book_category(tit, content, Category.LITERATURE)
        if cat == "cine":
            return Category.CINEMA
        if cat == "exposiciones":
            return Category.EXPO
        if cat == "teatro":
            return Category.THEATER
        if cat == "musica":
            return Category.MUSIC
        if cat == "literatura":
            if re_or(tit, "poesia"):
                return Category.POETRY
            if re_or(content, "lectura perform[aá]tica", flags=re.I):
                return Category.THEATER
            if re_or(tit, "club(es)? de lectura"):
                return find_book_category(tit, content, Category.READING_CLUB)
            if content.count("Diálogo") > 2 or re_or(
                content,
                r"Programa.*Participan",
                flags=re.I | re.S
            ):
                return find_book_category(tit, content, Category.CONFERENCE)
            if re_or(content, "presentaci[óo]n del libro", flags=re.I):
                return find_book_category(tit, content, Category.LITERATURE)
        w1 = ((plain_text(content) or "").strip().lower().split()+[""])[0]
        if w1 == "concierto":
            return Category.MUSIC
        if re.search(r"\bLectura de poemas\b", content, re.I):
            return Category.POETRY
        if re.search(r"proyecci[oó]n del documental", content, re.I):
            return Category.CINEMA
        if re.search(r"\b(conferencia|mesa redonda|debate|esta charla propone|seminario|p[oó]dcast)\b", content, re.I) or w1 in ("presentacion", "dialogo", "jornada"):
            return Category.CONFERENCE
        if re.search("Desfile de moda", content, flags=re.I):
            return Category.EXPO
        if re.search(r"Programa:.*\d+:\d+\.?\s+Diálogo (con|sobre)", content, flags=re.I | re.S):
            return Category.CONFERENCE
        if re.search(r"Participan\s*:.*(Turno de preguntas|Participan)", content, flags=re.I | re.S):
            return Category.CONFERENCE
        if re.search(r"Programa:.*Presenta y modera\s*:", content, flags=re.I | re.S):
            return Category.CONFERENCE
        if re.search(r"Bienvenida\s*:.*Participantes\s*:", content, flags=re.I | re.S):
            return Category.CONFERENCE
        if re_and(content, r"mesa \d+", "entrevista", flags=re.I):
            return Category.CONFERENCE
        if re_or(tit, "^[pP][oó]dcast"):
            return Category.CONFERENCE
        if w1 == "conversatorio":
            return Category.CONFERENCE
        if content.lower().count("periodista") > 3:
            return Category.CONFERENCE
        if cat == "politica":
            return Category.CONFERENCE
        if re_or(
            content,
            "Festival Centroam[eé]rica Cuenta",
        ):
            return Category.CONFERENCE
        logger.critical(str(CategoryUnknown(self.__w.url, cat)))
        return Category.UNKNOWN


if __name__ == "__main__":
    from core.log import config_log
    config_log("log/casaamerica.log", log_level=(logging.DEBUG))
    (CasaAmerica().get_events())
