from core.gancio import GancioPortal, Event as GancioEvent
from core.ics import IcsReader, IcsEventWrapper
from core.event import Cinema, Event, Place, Category, Session, CategoryUnknown, find_book_category
from core.util import plain_text, find_duplicates, re_or, re_and, get_domain, find_euros
from core.util.strng import find_all_directors
import re
import logging
from typing import Callable
from datetime import datetime
from core.md import MD
from portal.base import Base

logger = logging.getLogger(__name__)

re_sp = re.compile(r"\s+")

MONTH = r"(ene|feb|mar|abr|may|jun|jul|ago|sep|oct|nov|dic)"


def clean_name(name: str):
    name = re.sub(r"^\s*(" + "|".join([
        r"CLUB DE LECTUR[aⒶ] del Ateneo Libertario de Carabanchel\.? \d+ de "+MONTH+"\w*",
        r"Cinefórum veranieko del VERANEKO\.? Este martes \d+ de "+MONTH+"\w*",
    ]) + r")\s*", "", name, flags=re.I).strip()
    return name


def _search(rg: str, text: str):
    m = re.search(rg, text, flags=re.I)
    if m:
        x = m.group(0).strip()
        if len(x) > 0:
            return x


class MadConvoca(Base):
    def __init__(
        self,
        isOkDate: Callable[[datetime], bool] = None,
        cache: str | bool = True
    ):
        super().__init__(cache=cache)
        self.__pre = {
            "mad.convoca.la": "mc",
            "calendario.extinctionrebellion.es": "ex",
            "hacker.convoca.la": "hk",
        }
        self.__mad = GancioPortal(
            root="https://mad.convoca.la",
            isOkDate=isOkDate,
        )
        self.__ext = GancioPortal(
            root="https://calendario.extinctionrebellion.es",
            isOkDate=isOkDate
        )
        self.__hack = GancioPortal(
            root="https://hacker.convoca.la",
            isOkDate=isOkDate
        )
        self.__ics = IcsReader(
            "https://fal.cnt.es/events/lista/?ical=1",
            #"https://lahorizontal.net/events/lista/?ical=1",
            "https://madrid.cnt.es/agenda/lista/?ical=1",
            "https://movilizad.es/feed/instance/ics",
            isOkDate=isOkDate
        )

    def _get_events(self):
        ok_events: set[Event] = set()
        for gc in (self.__mad, self.__ext, self.__hack):
            for e in gc.get_events():
                event = self.__gancio_to_event(e)
                if event:
                    ok_events.add(event)
        done: set[str] = set()
        for e in self.__ics.events:
            if e.UID in done:
                continue
            done.add(e.UID)
            event = self.__ics_to_event(e)
            if event:
                ok_events.add(event)
        ok_events = set(Event.fusionIfSimilar(
            ok_events,
            ('name', 'place')
        ))

        def _mk_key_mame_place(e: Event):
            name = plain_text(e.name) or ''
            compact = re_sp.sub("", name)
            only_w = re.sub(r"\W", "", compact)
            for s in (only_w, compact, name):
                if len(s) > 10:
                    return (e.place, s)

        for evs in find_duplicates(
            ok_events,
            _mk_key_mame_place
        ):
            for e in evs:
                ok_events.remove(e)
            e = Event.fusion(*evs)
            e = self.__complete(e)
            ok_events.add(e)

        rt = tuple(sorted(e.merge(id=f"mc{e.id}") for e in ok_events))
        return rt

    def __is_ko_place(self, url: str, place: Place):
        if place is None:
            return True
        pa = f"{place.name or ''} {place.address or ''}".strip().lower()
        if pa in (
            "madrid en las calles",
            "en las calles madrid",
        ):
            return True
        if re_or(
            pa,
            "Robledo de Chavela",
            flags=re.I
        ):
            return True
        if get_domain(url) in (
            'calendario.extinctionrebellion.es',
        ):
            if not re_or(
                pa,
                "Madrid",
                flags=re.I
            ):
                return True
        return False

    def __gancio_to_event(self, e: GancioEvent):
        if len(e.sessions) == 0:
            return
        place = Place(
            name=e.place.name,
            address=e.place.address,
            latlon=e.place.get_latlon()
        ).normalize()
        if self.__is_ko_place(e.url, place):
            return None
        event = Event(
            url=e.url,
            id=self.__pre[get_domain(e.url)] + str(e.id),
            price=self.__find_gancio_price(e),
            name=clean_name(e.title),
            img=e.media[0] if e.media else None,
            category=self.__find_gancio_category(e),
            duration=e.duration,
            sessions=tuple(Session(date=s) for s in e.sessions),
            place=place,
            more=e.links[0] if e.links else None,
            description=e.get_full_description()
        )
        event = self.__fix_gancio(e, event) or event
        return event

    def __fix_gancio(self, e: GancioEvent, ev: Event):
        if not e.description:
            return
        text = MD.convert(e.description)
        if re_or(e.title, r"Cinef[óo]rum de la Rosa", flags=re.I):
            text = re.sub(r"\s*Cinef[óo]rum de la Rosa\s*", "\n", text, flags=re.I).strip()
            m = re.search(
                r"([^\.\(\)]+?) \((\d{4})\),? (?:una pel[ií]cula de|dir.?) ([^\.\(\)]+)",
                text,
                flags=re.I
            )
            if m:
                name, year, dr = map(str.strip, m.groups())
                ev = ev.merge(
                    category=Category.CINEMA
                ).fix_type().merge(
                    name=name,
                    year=int(year),
                    director=(dr, )
                )
                return ev

        if re_or(e.title, r"A la fresca en la Atenea", flags=re.I):
            text = re.sub(r"a la fresca( en la Atenea)?", "", text, flags=re.I)
            drs = find_all_directors(text)
            if len(drs) > 0:
                name = _search(r"\n[A-Z\s]{6,}\n", text)
                ev = ev.merge(
                    category=Category.CINEMA
                ).fix_type().merge(
                    director=drs,
                    name=name.capitalize() if name else e.name
                )
                return ev
        if re_or(e.title, r"^\s*Cine[\-\s]*f[óo]r[úu]m\s*$", flags=re.I):
            m = re.search(r"La pel[ií]cula elegida es [“”\"']([^“”\"']+)[“”\"']", text, flags=re.I)
            if m:
                ev = ev.merge(
                    category=Category.CINEMA
                ).fix_type()
                ev = ev.merge(
                    director=find_all_directors(text) or ev.director,
                    name=m.group(1)
                )
                return ev

    def __ics_to_event(self, e: IcsEventWrapper):
        if e.SUMMARY is None:
            return
        if re.match(r"^\s*CANCELADO[\. ].*", e.SUMMARY):
            return
        place = self.__find_ics_place(e)
        if place is None:
            return
        place = place.normalize()
        if self.__is_ko_place(e.URL, place):
            return None
        event = Event(
            id=e.UID,
            url=e.URL,
            name=e.SUMMARY,
            duration=e.duration or 60,
            img=e.ATTACH,
            price=self.__find_ics_price(e),
            #publish=e.str_publish,
            category=self.__find_ics_category(e),
            place=place,
            sessions=(
                Session(
                    date=e.DTSTART.strftime("%Y-%m-%d %H:%M"),
                ),
            ),
            description=e.get_full_description()
        )
        return event

    def __find_ics_price(self, e: IcsEventWrapper):
        prc = find_euros(e.DESCRIPTION)
        if prc is not None:
            return prc
        if re_or(
            e.DESCRIPTION,
            "venta de entradas",
            flags=re.I
        ):
            return 999
        return 0

    def __find_ics_category(self, e: IcsEventWrapper):
        def _has_cat(*args):
            for c in e.CATEGORIES:
                if re_or(c, *args, flags=re.I):
                    return True
            return False

        if re_or(
            e.SUMMARY,
            r"Asesorías? legal(es)?",
            r"Asesorías? laboral(es)?",
            ("Redes Libertarias", r"n[úu]mero", "revista"),
            r"Acto anual de gratitud a las socias y los socios",
            r"Antiespecis(ta|mo)",
            flags=re.I,
        ):
            return Category.NO_EVENT
        if re_and(
            e.SUMMARY,
            "presentaci[oó]n del?",
            ("libro", "novela"),
            flags=re.I,
        ):
            return Category.LITERATURE
        if re_or(
            e.SUMMARY,
            "exposici[oó]n(es)?",
            flags=re.I,
        ):
            return Category.EXPO
        if re_or(
            e.SUMMARY,
            "taller",
            "formaci[óo]n",
            flags=re.I,
        ):
            return Category.WORKSHOP
        if re_or(
            e.SUMMARY,
            "Ciclo de conferencias",
            "Charla Informativa",
            flags=re.I
        ):
            return Category.CONFERENCE
        if re_or(
            e.SUMMARY,
            "Club de lectura",
            flags=re.I
        ):
            return Category.READING_CLUB
        if re_or(
            e.SUMMARY,
            r"proyecci[oó]n de cortos",
            flags=re.I
        ):
            return Category.CINEMA

        if _has_cat(r"Proyecci[óo]n", "cinef[óo]rum"):
            return Category.CINEMA
        if _has_cat(r"Presentaci[óo]n del disco", "concierto"):
            return Category.MUSIC
        if _has_cat(r"mon[oó]logo", r"Lecturas? dramatizadas?"):
            return Category.THEATER
        if _has_cat(r"Presentación del libro", 'Libros'):
            return Category.LITERATURE
        if _has_cat(r"Mesa redonda", "Conferencias", "Charlas?", 'Homenaje'):
            return Category.CONFERENCE
        if _has_cat(r"salida"):
            return Category.VISIT

        if re_and(
            e.DESCRIPTION,
            "M[úu]sica",
            ("compositor", "voz", "viol[íi]n"),
            flags=re.I
        ):
            return Category.MUSIC
        if re_and(
            e.DESCRIPTION,
            ("Abre el acto", "Presenta", "modera"),
            ("Intervienen?", "con: "),
            flags=re.I
        ):
            return Category.CONFERENCE
        if re_or(
            e.DESCRIPTION,
            "conversa(re)?mos con",
            r"^Charla",
            flags=re.I
        ):
            return Category.CONFERENCE
        if _has_cat(r"exposiciones"):
            return Category.EXPO
        if re_or(
            e.SUMMARY,
            "concierto",
            flags=re.I
        ):
            return Category.MUSIC
        if get_domain(e.URL) == "movilizad.es":
            return Category.ACTIVISM
        if e.CATEGORIES:
            logger.critical(str(CategoryUnknown(e.source, f"{e.CATEGORIES} -- {e.SUMMARY}")))
        else:
            logger.critical(str(CategoryUnknown(e.source, f"{e}")))
        return Category.UNKNOWN

    def __find_ics_place(self, e: IcsEventWrapper):
        if not e.LOCATION:
            return None
        location = re_sp.sub(" ", e.LOCATION).strip()
        name = str(location)
        if len(location) == 0:
            return None
        if get_domain(e.URL) == "movilizad.es" and "Madrid" not in location:
            return None
        for k, v in {
            r"28\d{3} Madrid Comunidad de Madrid España": ""
        }.items():
            name = re.sub(k, v, name, flags=re.I)
        return Place(
            name=name,
            address=location,
            latlon=e.GEO
        )

    def __find_gancio_category(self, e: GancioEvent) -> Category:
        name = plain_text(e.title)
        txt_desc = MD.convert(e.description)
        tags: set[str] = set(map(plain_text, map(str.strip, e.tags)))
        isLibreria = re_or(e.place.name, "librer[íi]a", flags=re.I)

        def has_tag(*args):
            for a in args:
                if a in tags:
                    logger.debug(f"{e.id} tiene tag {a}")
                    return True
            return False

        def has_tag_or_title(*args):
            for t in tags:
                if re_or(t, *args, flags=re.I):
                    return True
            if re_or(name, *args, flags=re.I):
                return True
            if re_or(e.title, *args, flags=re.I):
                return True
            return False

        if re_or(
            name,
            r"Bienvenida Nuev[oax@e]s? Rebeldes?",
            r"Club de lectura en [aá]rabe",
            ("Bienvenida", r"Rebeli[óo]n", r"Extinci[oó]n"),
            r"Ven a desayunar",
            r"Desayuno en Magdalena",
            r"Desayuno domingo \d+ de",
            "Bienvenida Nuev[oax@e]s? Rebeldes?",
            r"Cena vegana las Regañas",
            ("Grupo", "masculinidades",),
            flags=re.I,
        ):
            return Category.NO_EVENT

        if isLibreria and re_or(
            name,
            "poes[íi]as?",
            flags=re.I
        ):
            return Category.POETRY
        if re_or(
            name,
            "Pelear desde el verso",
            "poemarios?",
            flags=re.I
        ):
            return Category.POETRY
        if re_or(
            txt_desc,
            "debatiremos sobre la novela",
            flags=re.I
        ):
            return Category.NARRATIVE
        if has_tag_or_title(
            "flinta",
            r"No[\-\s]*mixto", "Social Swing Queer"
        ) or re_or(
            txt_desc,
            r"Sesi[oó]n exclusiva para mujeres",
            flags=re.I
        ):
            return Category.NON_GENERAL_PUBLIC
        if re_or(
            e.place.name,
            r"online y en las calles",
            flags=re.I
        ):
            return Category.ACTIVISM

        if has_tag_or_title("Bookelarre") and re_or(e.place.name, "ateneo\b.*\bmaliciosa", flags=re.I):
            return Category.NON_GENERAL_PUBLIC
        if has_tag_or_title("infantil"):
            return Category.CHILDISH
        if has_tag_or_title(
            r"G\.A\.Fo",
            r"Ceuta",
            r"clases de castellano",
            r"Plenario villan[ao]",
            r"Consultor[ií]a energ[eé]tica",
            r"mesa ciudadana del [aá]rbol",
            r"Consultas laborales",
        ):
            return Category.NO_EVENT

        if has_tag_or_title("acampada") and has_tag_or_title("actuaciones"):
            return Category.PARTY
        if has_tag(
            "asamblea"
        ) or has_tag_or_title(
            r"D[iÍ]A MUNDIAL DE ACCI[oÓ]N",
            r'manifestaci[oó]n',
            r'concentraci[oó]n',
            r'regularizaci[oó]n extraordinaria',
            r'asamblea de vivienda',
            r"Recogida de firmas",
            r"Treque[\-\s]*Solidario",
            r"Proyecto Hebra",
            r"se buscan voluntari[aoxe@]s para",
            r"Trueque Solidario de Ropa",
            r"Asamblea\b[^\w]*\babierta",
            r"huelga"
        ):
            return Category.ACTIVISM
        if re_or(
            txt_desc,
            "Ven con tus peques",
            flags=re.I,
        ):
            return Category.CHILDISH
        if re_or(
            name,
            r"Presentaci[óo]n.* Marcha Republicana",
            r"Mesa informativa.* alquiler",
            r"recogida (de )?material",
            r"Marcha Republicana",
            ("Convocatoria", "Vivotecnia"),
            flags=re.I,
        ):
            return Category.ACTIVISM

        if has_tag_or_title(
            "kafeta",
            "GAME NIGHT",
            "Juegos de mesa",
            r"fiest[oó]n",
            "pinchada",
            "Sarao",
        ):
            return Category.PARTY
        if has_tag_or_title(
            "cine",
            "cinef[óo]rum",
            "cinebollum",
            "documental"
        ):
            return Category.CINEMA
        if has_tag("deporte") or has_tag_or_title("yoga", "pilates", "Liga Cooperativa de Baloncesto"):
            return Category.SPORT
        if has_tag_or_title(
            "taller",
            r"formaci[oó]n",
            "intercambio de idiomas",
            "hacklab",
            "laboratorio ciudadano",
            r"talleres",
            r"hack",
        ) or re_or(
            name,
            r"la uni en",
            "^clases de",
            "^curso de",
            ("no", "compres", "cose"),
            flags=re.I,
        ):
            return Category.WORKSHOP
        if re_or(name, "iniciaci[óo]n al",  flags=re.I) and has_tag("deporte", "gimnasia"):
            return Category.WORKSHOP
        if has_tag_or_title("presentaci[óo]n de libro", "^libro$", "Fanzine"):
            return find_book_category(name, txt_desc, Category.LITERATURE)
        if has_tag_or_title("teatro", "micro abierto", "performance", "mikro abierto"):
            return Category.THEATER
        if has_tag_or_title(
            "club de lectura",
            "Tertulia Literaria",
            "grupo de lectura",
            "clubdelectura",
            "grupodelectura",
            "bookelarre"
        ):
            return find_book_category(name, txt_desc, Category.READING_CLUB)
        if has_tag("concierto") or re_or(
            name,
            "^concierto",
            "ANARKO-M[ÚU]SICA",
            r"Jazz (4|for) a cause",
            r"ZAMBOMBA FLAMENCA",
            flags=re.I
        ):
            return Category.MUSIC
        if re_or(
            name,
            "fiesta",
            "Social Swing",
            "kabaret",
            "cañeo",
            "Paella Republicana",
            "Comida bailable",
            "gymkhana",
            r"Torneo de videojuegos",
            r"Verm[uú]",
            ("Software", ("Free", "libre"), ("day", "día")),
            flags=re.I,
        ):
            return Category.PARTY
        if re_or(name, "bicicritica", flags=re.I):
            return Category.SPORT
        if has_tag_or_title(
            "charlas?",
            "conversatorio",
            r"coloquios?",
            r"Psicolog[ií]a en el Ateneo",
            r"Conferencias?",
        ):
            return Category.CONFERENCE
        if re_or(
            name,
            "Charla-debate",
            "conferencia",
            "Discusi[oó]n cr[ií]tica sobre",
            "Presentaci[oó]n Informe",
            "^Charla:",
            "^Charla",
            "Charla Informativa",
            "Anarkademia",
            "conoce tus derechos",
            r"Jornadas? por",
            flags=re.I,
        ):
            return Category.CONFERENCE
        if re_or(name, "radio comunitaria", flags=re.I):
            return Category.WORKSHOP
        if has_tag_or_title("concierto", "swing") or has_tag("musica", "música"):
            return Category.MUSIC
        if has_tag_or_title("exposición", "exposici[óo]n", "miniexpo", "mini-expo"):
            return Category.EXPO
        if has_tag_or_title(
            "mesa ciudadana",
            "movilizaciones por",
            "15años15M",
            r"Asamblea\b.*\bPAH",
            r"^Salvemos",
        ):
            return Category.ACTIVISM
        if has_tag_or_title("teknokasa", 'a-k-m-e', 'kawin', r'Repair\s*Caf[eé]'):
            return Category.WORKSHOP
        if has_tag("salida") or (has_tag_or_title("paseo") and has_tag_or_title("historia")):
            return Category.VISIT
        if re_or(
            name,
            "Ruta",
            ("naturalista", "jar[áa]ma"),
            flags=re.I
        ):
            return Category.SPORT
        if re_or(
            name,
            "Filosof[ií]a PEC",
            flags=re.I
        ):
            return Category.READING_CLUB
        if re_or(
            name,
            "Pelis y Pili",
            flags=re.I
        ):
            return Category.CINEMA

        if re_or(
            txt_desc,
            r"Damos la charlita",
            "Charla cr[ií]tica",
            "charla sobre",
            "vendr[aá]n a conversar sobre",
            "conferencia",
            "conversaremos con",
            ("jornada", "auditorio"),
            "A lo largo de la charla",
            "conservatorio",
            ("Encuentros?", "conversaci[óo]n(es)?"),
            r"en este coloquio",
            r"Habr[aá] charla",
            flags=re.I,
        ):
            return Category.CONFERENCE
        if re_or(txt_desc, "m[uú]sica electr[óo]nica", flags=re.I):
            return Category.MUSIC
        if re_or(txt_desc, "hacer arte cutre", flags=re.I):
            return Category.WORKSHOP
        if re_or(
            txt_desc,
            r"VEN A JUGAR",
            ("performance", "micr[óo]fono abierto", "DJ Set(lists?)?"),
            ("Karaoke", r"DJ Set(s|lists?)?"),
            ("pintxadas?", "elektronikas?"),
            flags=re.I
        ):
            return Category.PARTY
        if re_or(txt_desc, "comedia perform[aá]tica", flags=re.I):
            return Category.THEATER
        if re_or(txt_desc, "taller(es)?", "Curso presencial", flags=re.I):
            return Category.WORKSHOP

        if re_or(
            txt_desc,
            "razonar en com[uú]n",
            "club de lectura",
            r"Lectura y discusi[oó]n p[uú]blica",
            r"grupo abierto de lectura",
            r"leer un texto y razonar",
            flags=re.I
        ):
            return find_book_category(name, txt_desc, Category.READING_CLUB)

        if isLibreria and re_or(
            name,
            "presentaci[oó]n",
            "El libro analiza",
            flags=re.I
        ):
            return find_book_category(name, txt_desc, Category.LITERATURE)
        if re_or(
            name,
            "Presentaci[óo]n del libro",
            flags=re.I
        ) or re_or(
            txt_desc,
            "Presentaci[óo]n del libro",
            flags=re.I
        ):
            return find_book_category(name, txt_desc, Category.LITERATURE)

        if has_tag("poesia"):
            return Category.POETRY
        if has_tag_or_title("asamblea abierta"):
            return Category.ACTIVISM
        if has_tag("marcha", "lavapiesallimite"):
            return Category.ACTIVISM
        if has_tag("excursion") and has_tag("somosierra"):
            return Category.SPORT
        if has_tag_or_title("dramaturgia"):
            return Category.THEATER
        if re_and(e.place.name, "^desde", "hasta", flags=re.I):
            return Category.ACTIVISM
        if re_or(e.title, "Plenario", flags=re.I):
            return Category.ACTIVISM

        if re_or(
            txt_desc,
            r"Hablaremos con .*? sobre su libro",
            r"presentar?mos el (nuevo )?libro",
            flags=re.I,
        ):
            return find_book_category(name, txt_desc, Category.LITERATURE)
        if re_or(
            txt_desc,
            r"proyectamos el documental",
            r"Duraci[oó]n del documental",
            r"proyecci[oó]n de la pel[ií]cula",
            r"cine de animaci[oó]n",
            flags=re.I,
        ):
            return Category.CINEMA
        if re_and(
            txt_desc,
            "hablaremos sobre",
            "trae tu libreta",
            flags=re.I,
        ):
            return Category.WORKSHOP
        if re_or(
            txt_desc,
            "Tu nube seca mi río",
            ("jornadas?", "charlas?"),
            flags=re.I,
        ):
            return Category.CONFERENCE
        if has_tag("ecoaldea") and has_tag("encuentro"):
            return Category.NO_EVENT
        if re_or(
            txt_desc,
            ("asamblea", r"c[óo]mo funcionamos", "participar"),
            r"MANIFESTACI[óO]N",
            r"CONCENTRACI[oÓ]N",
            r"crear un grupo de trabajo",
            r"No a La Tala",
            flags=re.I
        ):
            return Category.ACTIVISM
        if isLibreria:
            return find_book_category(name, txt_desc, Category.LITERATURE)
        if has_tag_or_title(
            "encuentros?"
        ):
            return Category.CONFERENCE
        if has_tag_or_title(
            "caja de resistencia"
        ):
            return Category.ACTIVISM
        if has_tag_or_title("danza"):
            return Category.DANCE
        logger.critical(str(CategoryUnknown(e.url, f"{e}")))
        return Category.UNKNOWN

    def __find_gancio_price(self, e: GancioEvent):
        prc = find_euros(e.description)
        if prc is not None:
            return prc
        return 0


if __name__ == "__main__":
    from core.log import config_log
    config_log("log/madconvoca.log", log_level=logging.INFO)
    m = MadConvoca()
    e = m.get_events()
