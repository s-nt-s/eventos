#!/usr/bin/env python3

from core.event import Event, Category, Session, Cinema
from core.ics import SimpleIcsEvent
from core.j2 import Jnj2, toTag, dom_simplify, simplify
from datetime import datetime, timedelta, date
from core.log import config_log
from core.img import MyImage
from core.util import dict_add, get_domain, to_datetime, uniq
import logging
from os import environ
from os.path import isfile
from typing import Tuple, Dict, Set
from core.filemanager import FM
import math
import bs4
import re
import pytz
from core.rss import EventosRss
from collections import defaultdict
from portal.event_collector import EventCollector
from core.publish import PublishDB
from core.web import WEB
from typing import NamedTuple
from core.dwn import DWN
from enum import Enum


config_log("log/build_site.log")
logger = logging.getLogger(__name__)
if environ.get("PAGE_OUT") is None:
    environ["PAGE_OUT"] = "out/"

PAGE_URL = environ['PAGE_URL']
OUT = environ["PAGE_OUT"]
WHITE = (255, 255, 255)
STR_TODAY = date.today().strftime("%Y-%m-%d")


PUBLISHDB = PublishDB(
    name="publish.txt",
    local=OUT,
    remote=PAGE_URL
)

CLSS = defaultdict(list)
CLSS_COUNT = defaultdict(int)

EC = EventCollector(
    max_price={
        Category.ACTIVISM: 0,
        Category.CINEMA: 6,
        Category.OTHERS: 10,
    },
    max_sessions=15,
    publish=PUBLISHDB,
    categories=(
        Category.ACTIVISM,
        Category.CINEMA,
        Category.MUSIC,
        Category.THEATER,
        Category.DANCE,
        Category.CONFERENCE,
        Category.VISIT,
        Category.MAGIC,
        Category.UNKNOWN,
        Category.LITERATURE,
        Category.WORKSHOP,
        Category.PARTY,
        Category.READING_CLUB,
    )
)


class FakeImg(NamedTuple):
    url: str
    background: tuple[int, int, int]
    orientation: str
    source: str


def get_current_img(*urls: str):
    url_img: dict[str, FakeImg] = {}
    soup = WEB.safe_get_cached_soup(PAGE_URL+"/")
    if soup is None:
        return url_img
    for i in soup.select("div.img"):
        background = tuple(map(
            int,
            re.findall(r"\d+", i.attrs.get("style", ""))
        ))
        if len(background) != 3:
            continue
        zoom = i.select_one("a.zoom")
        img = i.select_one("img.cartel")
        if None in (zoom, img):
            continue
        cls = set(img.attrs["class"]).intersection({
            "portrait", "landscape"
        })
        if len(cls) != 1:
            continue
        i = FakeImg(
            orientation=cls.pop(),
            background=background,
            url=img.attrs["src"],
            source=zoom.attrs["href"],
        )
        if i.source in urls:
            url_img[i.source] = i
    ok = DWN.dwn(OUT+"img/", *(i.url for i in url_img.values()))
    for k, i in list(url_img.items()):
        if i.url not in ok:
            del url_img[k]
    return url_img


def distance_to_white(*color) -> Tuple[int]:
    arr = []
    for c in color:
        d = math.sqrt(sum([(c1 - c2) ** 2 for c1, c2 in zip(c, WHITE)]))
        arr.append(d)
    return tuple(arr)


def get_trim_image(im: MyImage):
    tr = im.trim()
    if tr is None or tr.isKO:
        return None
    if (im.isLandscape and tr.isPortrait):
        return tr
    if len(set(im.im.size).intersection(tr.im.size)) == 1:
        return tr
    diff_height = abs(im.im.height-tr.im.height)
    diff_width = abs(im.im.width-tr.im.width)
    if diff_height < (im.im.height*0.10) and diff_width > (im.im.width*0.20):
        return tr
    if diff_width < (im.im.width*0.10) and diff_height > (im.im.height*0.20):
        return tr
    dist = distance_to_white(im.get_corner_colors().get_most_common())
    if max(dist) < 260:
        return tr
    return None


def add_image(e: Event):
    if e.img is None:
        return (None, e)
    local = f"img/{e.id}.jpg"
    file = OUT+local
    im = URL_IMG.get(e.img)
    if isinstance(im, FakeImg):
        logger.debug(f"Se reutiliza la imagen {im.url}")
        return (im, e)
    if im is None:
        im = MyImage.get(e.img)
    if isfile(file):
        lc = MyImage(file, parent=im, background=im.background)
    else:
        if im.isKO:
            return (im, e)
        width = 500
        height = [im.im.height, 300, width*(9/16)]
        im = get_trim_image(im) or im
        tb = im.thumbnail(width=width, height=min(height))
        if tb is None or tb.isKO:
            return (im, e)
        lc = tb.save(file, quality=80)
        if lc is None or lc.isKO:
            return (im, e)
    lc.url = PAGE_URL+'/'+local
    return (lc, e)


eventos = EC.get_events()

null_zone = "Otra"
sesiones: Dict[str, Set[int]] = {}
sin_sesiones: Set[int] = set()
categorias: Dict[Category, int] = {}
zones: Dict[str, int] = {}
places: Dict[str, int] = {}
domains: Dict[str, int] = {}
precios: Dict[int, int] = {}
horas: Dict[str, int] = {}

for e in eventos:
    price = int(round(e.price))
    categorias[e.category] = categorias.get(e.category, 0) + 1
    zones[e.place.zone or null_zone] = zones.get(e.place.zone or null_zone, 0) + 1
    places[e.place.name] = places.get(e.place.name, 0) + 1
    precios[price] = precios.get(price, 0) + 1
    CLSS[e.id].append(f"e{price}")
    for d in set(map(get_domain, e.iter_urls())):
        if d is not None:
            domains[d] = domains.get(d, 0) + 1
            CLSS[e.id].append(dom_simplify(d))
    if len(e.sessions) == 0:
        sin_sesiones.add(e.id)
        continue
    for f in e.sessions:
        f, h = f.date.split()
        dict_add(sesiones, f, e.id)
        ch = 'h'+h.replace(":", "")
        if ch not in CLSS[e.id]:
            horas[h] = horas.get(h, 0) + 1
            CLSS[e.id].append(ch)

zones = dict(sorted(zones.items(), key=lambda kv: (int(kv[0] == null_zone), kv)))


def event_to_ics_description(e: Event, s: Session):
    urls = list(uniq(e.url, *e.also_in, s.url, e.more))

    def _iter_urls(*searchs: str | re.Pattern):
        for srch in searchs:
            for i in range(len(urls)-1, -1, -1):
                u = urls[i]
                if isinstance(srch, str):
                    if get_domain(u) == srch:
                        del urls[i]
                        yield u
                elif isinstance(srch, re.Pattern):
                    if srch.search(u):
                        del urls[i]
                        yield u

    lines: list[str] = []
    price = str(int(e.price)) if int(e.price) == e.price else f"{e.price:.2f}"

    url_shop = next(_iter_urls(
        re.compile(r"\btienda\.madrid-destino\.com/es/.+/\d+(/|$)", flags=re.I),
        "eventim-light.com",
        "ticket.caixaforum.org",
        "entradas.aliro.academiadecine.com",
        "entradasfilmoteca.sacatuentrada.es",
        "espacio.fundaciontelefonica.com",
        "teatromonumental.entradas.com",
        "cine.entradas.com",
        "entradas.museoreinasofia.es",
        "entradasfilmoteca.sacatuentrada.es",
        "kinetike.com",
        "march.es",
        "tienda.madrid-destino.com",
        "tickets.caixaforum.org",
        "giglon.com",
        "es.patronbase.com",
        "casaasia.powerappsportals.com",
        re.compile(r"\blacasaencendida\.es/.*eventId=\d+", flags=re.I),
        "lacasaencendida.es",
        "teatromonumental.es",
        "tickets.lamariqueen.com",
        "reservaentradas.com",
        "madrid.extranet-aec.com",
        re.compile(r"https?://madrid\.extranet-aec\.com/carts", flags=re.I),
        "eventbrite.es"
    ), None)
    if url_shop is None and e.price > 0:
        url_shop = next(_iter_urls(
            "culturalcala.es",
            "centrocentro.org",
            "condeduquemadrid.es",
            "cinetecamadrid.com",
            "mataderomadrid.org",
            "teatrocircoprice.es",
            "teatroespanol.es"
        ), None)

    if url_shop is None:
        lines.append(f"{price} €")

    PAPEL = ("gestiona3.madrid.org", "gestiona.comunidad.madrid")
    DIGITAL = "madrid.ebiblio.es"
    for u in _iter_urls(
        "filmaffinity.com",
        "imdb.com",
        "goodreads.com",
        re.compile(r"^https?://[a-z]+\.wikipedia\.org/", flags=re.I),
        "wikipedia.org",
        "gestiona3.madrid.org",
        "madrid.ebiblio.es",
    ):
        dom = get_domain(u)
        if dom in PAPEL:
            lines.append(f"Disponible en papel en {u}")
        elif dom == DIGITAL:
            lines.append(f"Disponible en digital en {u}")
        else:
            lines.append(u)

    if url_shop is not None:
        #d_shop = get_domain(url_shop)
        if e.price == 0:
            lines.append(f"Gratis con reserva en {url_shop}")
        else:
            lines.append(f"{price} € en {url_shop}")

    for u in urls:
        lines.append(u)

    return "\n\n".join(lines)


def event_to_ics(now: datetime, e: Event | Cinema, s: Session, img: MyImage):
    description = event_to_ics_description(e, s)
    dtstart = to_datetime(s.date)
    dtend = dtstart + timedelta(minutes=(s.duration or e.duration or 120))
    #url_img = img.url if img else e.img
    sumary = s.title or e.name
    if isinstance(e, Cinema) and e.cycle is None and any((e.filmaffinity, e.imdb)):
        if e.year and str(e.year) not in sumary:
            sumary = f"{sumary} ({e.year})"
    return SimpleIcsEvent(
        uid=f"{e.id}_{s.id}",
        dtstamp=now,
        url=(s.url or e.url),
        categories=str(e.category),
        summary=sumary,
        description=description,
        location=e.place.address,
        organizer=e.place.name,
        dtstart=dtstart,
        dtend=dtend,
        #img=url_img
    )


logger.info("Añadiendo imágenes")
URL_IMG: dict[str, FakeImg|MyImage] = {}
imgs = set(e.img for e in eventos if e.img)
URL_IMG.update(get_current_img(*imgs))
URL_IMG.update(MyImage.get_all(*(e.img for e in eventos if e.img and e.img not in URL_IMG)))
img_eventos = tuple(map(add_image, eventos))

NOW = datetime.now(tz=pytz.timezone('Europe/Madrid'))
STR_TODAY = NOW.strftime("%Y-%m-%d")
logger.info("Añadiendo ics")
session_ics: Dict[str, str] = dict()
icsevents = []
for img, e in img_eventos:
    for s in e.sessions:
        ics = event_to_ics(NOW, e, s, img)
        uid = ics.uid.lower()
        session_ics[e.id+s.id] = uid
        ics.dumpme(f"out/cal/{uid}.ics")
        icsevents.append(ics)
SimpleIcsEvent.dump("out/eventos.ics", *icsevents)


logger.info("Creando web")


def set_icons(html: str, **kwargs):
    a: bs4.Tag
    soup = bs4.BeautifulSoup(html, 'html.parser')
    for a in soup.find_all("a", string=re.compile(r"\s*🔗\s*")):
        txt = a.get_text().strip()
        href = a.attrs["href"]
        dom = get_domain(href)
        dom = dom.rsplit(".", 1)[0]
        ico = {
            "festivaldejazzmadrid": "https://festivaldejazzmadrid.com/wp-content/themes/booth-child/favicon.ico",
            "pianocitymadrid": "https://pianocitymadrid.es/wp-content/uploads/2024/05/cropped-PCM_LOGO_DEF-2-32x32.png",
            "autocines": "https://autocines.com/wp-content/uploads/2021/01/cropped-favicon-32x32-1-32x32.png",
            #"filmaffinity": "https://www.filmaffinity.com/favicon.png",
            "filmaffinity": "📽",
            "atrapalo": "https://www.atrapalo.com/favicon.ico",
            "google": "https://www.google.es/favicon.ico",
            "cinesa": "https://www.cinesa.es/scripts/dist/favicon/es/favicon.ico",
            "yelmocines": "https://eu-static.yelmocines.es/img/favicon.ico",
            "lavaguadacines": "https://lavaguadacines.es/assets/images/favicon.jpg",
            "madrid": "https://www.madrid.es/favicon.ico",
            "21distritos": "https://21distritos.es/CD_Favicon_generico.jpg",
            "centrodanzamatadero": "https://www.centrodanzamatadero.es/themes/custom/centro_danza/favicon.ico",
            "salaberlanga": "https://salaberlanga.com/wp-content/uploads/2023/09/cropped-cropped-favicon-berlanga-bn-300x300-1-32x32.png",
            "cinetecamadrid": "https://www.cinetecamadrid.com/themes/custom/cineteca_theme/favicon.ico",
            "imdb": "https://m.media-amazon.com/images/G/01/imdb/images-ANDW73HA/favicon_desktop_32x32._CB1582158068_.png",
            "teatroreal": "https://www.teatroreal.es/themes/custom/teatro_real/favicon.ico",
            "semanacienciamadrid": "https://www.semanacienciamadrid.org/themes/custom/bs5fmmd/favicon.ico",
            "condeduquemadrid": "https://www.condeduquemadrid.es/themes/custom/condebase_theme/icon_app/favicon-16x16.png",
            "docs.google": "https://ssl.gstatic.com/docs/spreadsheets/forms/favicon_qp2.png",
            "drive.google": "https://ssl.gstatic.com/images/branding/product/1x/drive_2020q4_32dp.png",
            "forms.office": "https://cdn.forms.office.net/images/favicon.ico",
            "goodreads": "https://www.goodreads.com/favicon.ico",
            "teatroespanol": "https://www.teatroespanol.es/themes/custom/teatroespanol_v2/favicon.ico",
            "wikipedia": "https://es.wikipedia.org/static/favicon/wikipedia.ico",
            "mataderomadrid": "https://www.mataderomadrid.org/themes/custom/new_matadero/favicon.ico",
            "centrocentro": "https://www.centrocentro.org/sites/default/files/favicon_1.ico",
            "casalector.fundaciongsr": "https://casalector.fundaciongsr.org/wp-content/uploads/2017/09/apple-touch-icon-72x72.png",
            "teatrocircoprice": "https://www.teatrocircoprice.es/themes/custom/circoprice_theme/favicon.ico",
            "teatromonumental": "https://www.teatromonumental.es/wp-content/uploads/fbrfg/favicon.svg",
            "gestiona3.madrid": "https://madrid.ebiblio.es/favicon/espa.ico",
            "madrid.ebiblio": "https://madrid.ebiblio.es/favicon/espa.ico",
            "gestiona.comunidad": "https://gestiona.comunidad.madrid/favicon.ico",
            "lacasaencendida": "https://cdn.lacasaencendida.es/images/favicon/favicon.svg",
            "caixaforum": "https://sites.fundacionlacaixa.org/favicons/favicon.ico",
            "casademexico": "https://www.casademexico.es/wp-content/uploads/2025/09/cropped-favicon-fcdme-32x32.png",
            "intermediae": "https://www.intermediae.es/themes/custom/intermediae_theme/favicon.ico",
            "medialab-matadero": "https://www.medialab-matadero.es/themes/custom/medialab_theme/favicon.ico",
            "youtube": "https://www.youtube.com/s/desktop/1afc1cab/img/favicon.ico",
            "eventbrite": "https://cdn.evbstatic.com/s3-build/perm_001/765d40/django/images/favicons/favicon-16x16.png",
            "intermediae": "https://www.intermediae.es/themes/custom/intermediae_theme/favicon.ico",
            "serreria-belga": "https://www.serreria-belga.es/themes/custom/serreria_belga/favicon.ico",
            "docta.ucm": "https://docta.ucm.es/assets/dspace/images/favicons/favicon.ico",
        }.get(dom)
        if re.search(r"/biblio_publicas/cgi-bin/abnetopac\?TITN=", href):
            ico = "https://madrid.ebiblio.es/favicon/espa.ico"
        if ico is None:
            continue
        cls = dom.replace(".", "_")
        if len(ico) == 1:
            a.string = ico
        else:
            a.string = ""
            a.append(toTag(f'<img src="{ico}" class="ico {cls}" alt="{txt}"/>'))
        tit = {
            "filmaffinity": "Ver en Filmaffinity",
            "atrapalo": "Buscar en Atrapalo",
            "google": "Buscar en Google",
            "21distritos": "Ver en 21distritos.es",
            "goodreads": "Ver en Goodreads",
            "wikipedia": "Ver en Wikipedia"
        }.get(dom)
        if tit and not a.attrs.get("title"):
            a.attrs["title"] = tit
    return str(soup)


def get_novedad(x: int):
    ids: set[str] = set()
    PBLSH = sorted(set((e.publish for e in eventos if e.publish and e.publish <= STR_TODAY)), reverse=True)
    if len(PBLSH) == 0:
        return set()
    index = min(x, len(PBLSH)-1)
    NEWS = PBLSH[index]
    for e in eventos:
        if e.publish is None or NEWS <= e.publish:
            ids.add(e.id)
    return ids


id_novedad = get_novedad(1)
if len(id_novedad) > 40:
    id_novedad = get_novedad(0)


for i in id_novedad:
    CLSS[i].append("novedad")

for arr in CLSS.values():
    for a in arr:
        CLSS_COUNT[a] = CLSS_COUNT[a] + 1


j = Jnj2("template/", OUT, favicon="📅", post=set_icons)
j.create_script(
    "rec/info.js",
    SESIONES=sesiones,
    SIN_SESIONES=sin_sesiones,
    replace=True,
)
j.save(
    "index.html",
    now=NOW,
    eventos=img_eventos,
    clss=CLSS,
    clss_count=CLSS_COUNT,
    categorias=categorias,
    session_ics=session_ics,
    places=places,
    domains=domains,
    precios=precios,
    zones=zones,
    horas=horas,
    null_zone=null_zone,
    count=len(eventos),
    precio=round(max(e.price for e in eventos)),
    fecha=dict(
        ini=min(sesiones.keys()),
        fin=max(sesiones.keys())
    )
)
logger.info("Creando rss")
EventosRss(
    destino=OUT,
    root=PAGE_URL,
    eventos=eventos
).save("eventos.rss")


def _re_parse(obj):
    if isinstance(obj, Enum):
        return str(obj)


def _save(name: str, evs: list[Event | Cinema]):
    logger.info(f"Generando {name}")
    FM.dump(
        OUT+name,
        evs,
        compact=True,
        re_parse=_re_parse
    )


_save("eventos.json", eventos)


def dump_data(name: str, evs: list[Event]):
    if len(evs) == 0:
        return
    _save(f"{name}.json", evs)
    icsevents: list[SimpleIcsEvent] = []
    for e in evs:
        for s in e.sessions:
            ics = event_to_ics(NOW, e, s, None)
            icsevents.append(ics)
    SimpleIcsEvent.dump(f"out/{name}.ics", *icsevents)


for c in set(e.category for e in eventos):
    name = simplify(c)
    evs = [e for e in eventos if e.category == c]
    dump_data(name, evs)


for d in domains.keys():
    name = dom_simplify(d)
    evs = [e for e in eventos if d in map(get_domain, e.iter_urls())]
    dump_data(name, evs)


PUBLISHDB.dump()
logger.info("Fin")
