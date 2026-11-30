import re
from typing import List, Dict, Union, Set, Tuple, Optional, Callable, TypeVar, Iterable
from bs4 import Tag, BeautifulSoup
import logging
from unidecode import unidecode
import pytz
from datetime import datetime
from math import radians, sin, cos, sqrt, atan2
from collections import Counter, defaultdict
from os import environ
from url_normalize import url_normalize
from urllib.parse import urlparse, parse_qs, parse_qsl, urlsplit, urlencode, urlunparse, ParseResult, unquote
from functools import cache
import requests
from datetime import date
from enum import Enum
import holidays

from typing import Any
from dataclasses import is_dataclass, asdict
from types import MappingProxyType


import uuid

UUID_NAMESPACE = uuid.UUID('00000000-0000-0000-0000-000000000000')

T = TypeVar('T')
KeyTuple = TypeVar("KeyTuple", bound=tuple)
ValObject = TypeVar("ValObject", bound=object)

logger = logging.getLogger(__name__)

MONTH = ('ene', 'feb', 'mar', 'abr', 'may', 'jun', 'jul', 'ago', 'sep', 'oct', 'nov', 'dic')

re_sp = re.compile(r"\s+")

tag_concat = ('u', 'ul', 'ol', 'i', 'em', 'strong')
tag_round = ('u', 'i', 'em', 'span', 'strong', 'a')
tag_trim = ('li', 'th', 'td', 'div', 'caption', 'h[1-6]')
tag_right = ('p',)
heads = ("h1", "h2", "h3", "h4", "h5", "h6")
block = heads + ("p", "div", "table", "article")
inline = ("span", "strong", "i", "em", "u", "b", "del")


def _to_num(x: int | float | str):
    f = float(x)
    i = int(f)
    if f == i:
        return i
    return f


def to_num(x: str):
    if x is None:
        return None
    if isinstance(x, (int, float)):
        return _to_num(x)
    if not isinstance(x, str):
        raise ValueError(x)
    x = x.strip()
    if re.search(r"[^\d\.,]", x):
        raise ValueError(x)
    m = re.match(r"^.*([,\.])\d{1,2}$", x)
    if m:
        sep = m.group(1)
        ent, dec = x.rsplit(sep, 1)
        if ent.count(sep) > 0:
            raise ValueError(x)
        ent = re.sub(r"[\.,]", "", ent)
        if not ent.isdecimal():
            raise ValueError(x)
        x = f"{ent}.{dec}"
    return _to_num(x)



def round_to_even(x):
    up = int((x + 2) // 2) * 2
    down = int(x // 2) * 2
    if x == int(x):
        return down
    if abs(x - down) < abs(x - up):
        return down
    return up


def get_domain(url: str):
    if url is None or len(url) == 0:
        return None
    parsed_url: ParseResult = urlparse(url)
    domain = parsed_url.netloc
    domain = domain.lower()
    domain = re.sub(r"^(w+\d*)\.", "", domain)
    domain = re.sub(r"^(es|en)\.", "", domain)
    domain = re.sub(r":\d+$", "", domain)
    return domain


def get_img_src(n: Tag):
    if n is None:
        return None
    src = n.attrs.get('src')
    if not isinstance(src, str):
        return None
    src = src.rstrip(" /").strip()
    if len(src) == 0:
        return None
    sch = src.split("://")[0].lower()
    if sch not in ("https", "http"):
        return None
    name = src.rsplit("/", 1)[-1]
    if "." not in name:
        return None
    return src


def get_a_href(n: Tag):
    if n is None:
        return None
    href = n.attrs.get('href')
    if not isinstance(href, str):
        return None
    href = href.strip()
    if len(href) == 0:
        return None
    sch = href.split("://")[0].lower()
    if sch not in ("https", "http"):
        return None
    return href


def get_obj(*args, **kwargs) -> dict:
    if len(args) != 0 and len(kwargs) != 0:
        raise ValueError()
    if len(args) > 1:
        raise ValueError()
    if len(args) == 0:
        return kwargs
    obj = args[0]
    if obj is not None and not isinstance(obj, (dict, list)):
        raise ValueError()
    return obj


def trim(s: str):
    if s is None:
        return None
    s = s.strip()
    if len(s) == 0:
        return None
    return s


def get_text(n: Tag):
    if n is None:
        return None
    txt = n.get_text()
    txt = re_sp.sub(r" ", txt)
    txt = txt.strip()
    if len(txt) == 0:
        return None
    return txt


def dict_add(obj: Dict[str, Set], a: str, b: Union[str, int, List[str], Set[str], Tuple[str]]):
    if a not in obj:
        obj[a] = set()
    if isinstance(b, (str, int)):
        obj[a].add(b)
    else:
        obj[a] = obj[a].union(b)


def plain_text(s: Union[str, Tag], is_html=False):
    if isinstance(s, str) and is_html:
        s = BeautifulSoup(s, "html.parser")
    if isinstance(s, Tag):
        for n in s.findAll(["p", "br"]):
            n.insert_after(" ")
        s = get_text(s)
    if s is None:
        return None
    faken = "&%%%#%%%#%%#%%%%%%&"
    s = re.sub(r"[,\.:\(\)\[\]¡!¿\?\"']", " ", s).lower()
    s = s.replace("ñ", faken)
    s = unidecode(s)
    s = s.replace(faken, "ñ")
    s = re_sp.sub(" ", s).strip()
    if len(s) == 0:
        return None
    return s


@cache
def _mk_re(s: str, flags: int = 0):
    reg = str(s)
    if reg[0] not in " ^,<>":
        reg = r"\b" + reg
    if reg[-1] not in " $,/:<>":
        reg = reg + r"\b"
    return re.compile(reg, flags=flags)


def re_or(s: str, *args: Union[str, Tuple[str]], flags=0):
    if s is None or len(s) == 0 or len(args) == 0:
        return None
    for r in args:
        if isinstance(r, tuple):
            b = re_and(s, *r, flags=flags)
            if b is not None:
                return b
        else:
            if _mk_re(r, flags=flags).search(s):
                return r
    return None


def re_and(s: str, *args: Union[str, Tuple[str]], flags=0):
    if s is None or len(s) == 0 or len(args) == 0:
        return None
    arr = []
    for r in args:
        if isinstance(r, tuple):
            b = re_or(s, *r, flags=flags)
            if b is None:
                return None
            arr.append(b)
        else:
            if _mk_re(r, flags=flags).search(s):
                arr.append(r)
            else:
                return None
    txt = " AND ".join(arr)
    return txt


def to_datetime(s: str):
    if s is None:
        return None
    tz = pytz.timezone('Europe/Madrid')
    dt = datetime.strptime(s, "%Y-%m-%d %H:%M")
    return tz.localize(dt)


def getKm(lat1: float, lon1: float, lat2: float, lon2: float):
    # Radio de la Tierra en kilómetros
    R = 6371.0

    lat1_rad = radians(lat1)
    lon1_rad = radians(lon1)
    lat2_rad = radians(lat2)
    lon2_rad = radians(lon2)

    dlat = lat2_rad - lat1_rad
    dlon = lon2_rad - lon1_rad

    # Fórmula de Haversine
    a = sin(dlat / 2)**2 + cos(lat1_rad) * cos(lat2_rad) * sin(dlon / 2)**2
    c = 2 * atan2(sqrt(a), sqrt(1 - a))

    # Distancia
    distance = R * c
    return abs(distance)


def my_filter(iterable: Iterable[T], func: Callable[[T], bool]) -> Tuple[List[T], List[T]]:
    ok: List[T] = []
    ko: List[T] = []
    for i in iterable:
        if func(i) is True:
            ok.append(i)
        else:
            ko.append(i)
    return ok, ko


def get_main_value(arr: List[T], default: Optional[T] = None, min_ocurrence: int = 0) -> Union[T, None]:
    if arr is None:
        return default
    arr = list(arr)
    if len(arr) == 0:
        return default
    contador = Counter(arr)
    max_rep = max(contador.values())
    if max_rep < min_ocurrence:
        return default
    ok: set[str] = set()
    for e in arr:
        if contador[e] == max_rep:
            if not isinstance(e, str):
                return e
            ok.add(e)
    if len(ok) == 0:
        return default
    return sorted(ok, key=lambda x: (-len(x), x))[0]


def to_uuid(s: str):
    try:
        _ = uuid.UUID(s)
        return s.upper()
    except ValueError:
        return str(uuid.uuid5(UUID_NAMESPACE, s)).upper()


def uniq(*args: Union[str, None]):
    arr: List[str] = []
    for a in args:
        if a not in (None, '') and a not in arr:
            arr.append(a)
    return arr


def iter_chunk(size: int, args: list):
    arr = []
    for a in args:
        arr.append(a)
        if len(arr) == size:
            yield arr
            arr = []
    if arr:
        yield arr


def get_env(*args: str, default: str = None) -> str | None:
    for a in args:
        v = environ.get(a)
        if isinstance(v, str):
            v = v.strip()
            if len(v):
                return v
    return default


def tp_join(a: tuple | None, b: tuple | None):
    arr = []
    if isinstance(a, list):
        a = tuple(a)
    if isinstance(b, list):
        b = tuple(a)
    for x in (a or tuple()) + (b or tuple()):
        if x is not None and x not in arr:
            arr.append(x)
    return tuple(arr)


def find_duplicates(
    evs: Iterable[ValObject],
    mk_key: Callable[[ValObject], Optional[KeyTuple]],
) -> Tuple[Tuple[ValObject, ...], ...]:
    data_set: Dict[KeyTuple, List[ValObject]] = defaultdict(list)
    for e in evs:
        k = mk_key(e)
        if k is not None and e not in data_set[k]:
            data_set[k].append(e)
    data: list[Tuple[ValObject, ...]] = []
    for k, v in data_set.items():
        if len(v) > 1:
            data.append(tuple(v))
    return tuple(data)


def clean_url(url: str) -> str:
    if url is None:
        return None
    m = re.match(
        r"^https?://(?:www\.)?eventbrite\.[a-z]+/e/.*?(\d+)(?:$|[\?#].*)",
        url
    )
    if m:
        return "https://www.eventbrite.es/e/"+m.group(1)
    m = re.match(
        r"^https?://(?:www\.)?eventos\.(uc3m|ucm|uam|urjc|uah)\.es/.*?/(\d+)(?:$|[\?#/].*)",
        url
    )
    if m:
        return "https://eventos."+m.group(1)+".es/"+m.group(2)
    sub_url = _find_sub_url(url)
    if sub_url:
        return clean_url(sub_url)
    return url


def _find_sub_url(url: str):
    if not isinstance(url, str):
        return None
    parsed = urlparse(url)
    for tail, key in {
        "safelinks.protection.outlook.com": "url",
    }.items():
        if parsed.netloc != tail and not parsed.netloc.endswith("."+tail):
            continue
        params = parse_qs(parsed.query)
        urls_quote = params.get(key, [])
        for u in map(unquote, urls_quote):
            if u.lower().startswith(("http://", "https://")):
                return u


def normalize_url(url: str, *tail: str) -> str:
    norm_url = url_normalize(url)
    parsed = urlparse(norm_url)
    query_params = parse_qsl(parsed.query, keep_blank_values=True)

    new_params = [p for p in query_params if p[0] not in tail]
    for param in tail:
        if param in dict(query_params):
            new_params.append((param, dict(query_params)[param]))

    new_query = urlencode(new_params)
    new_unparse = urlunparse(parsed._replace(query=new_query))
    return new_unparse


def find_euros(*prices: Union[str, None]) -> None | float | int:
    for prc in prices:
        if prc is None:
            continue
        if re_or(
            prc,
            r"^\s*(gratuito|gratis)( (con )?previo registro)?\s*$",
            r"^gratis, ",
            r"(gratuit[ao] (para|con)|(entrada|acceso) (gratuit[oa]|libre)|actividad(es)? gratuitas?)",
            r"gratuito previa descarga",
            r"Taller(es)? gratuitos?",
            r"GratuitoReserva",
            flags=re.I
        ):
            return 0
        eur: set[float] = set()
        for rg in (
            r"(\d[\d\.,]*)\s*(?:€|euros?|eur\b)",
            #r"(\d[\d\.,]*)\s*(?:eur)\b",
        ):
            for s in re.findall(rg, prc, flags=re.I):
                p = to_num(s)
                eur.add(p)
        if len(eur):
            return max(eur)



@cache
def get_festivos(year: int):
    dates = _get_festivos_from_calendarioslaborales(year)
    if len(dates) > 0:
        return tuple(sorted(dates))
    hol = holidays.country_holidays(
        country="ES",
        subdiv="MD",
        years=year
    )
    return tuple(sorted(hol.keys()))


def _safe_soup(url: str):
    try:
        r = requests.get(url)
        r.raise_for_status()
        return BeautifulSoup(r.content, 'html.parser')
    except Exception as e:
        logger.critical(f"{url} {e}")


def _get_festivos_from_calendarioslaborales(year: int):
    dates: set[date] = set()
    if year > (date.today().year + 10):
        return dates
    soup = _safe_soup(f"https://www.calendarioslaborales.com/calendario-laboral-madrid-{year}.htm")
    if soup is None:
        return dates
    for month, div in enumerate(soup.select("div.calendar-row div.month")):
        for td in div.select("td"):
            cls = td.attrs.get('class')
            if isinstance(cls, str):
                cls = cls.strip().split()
            if cls is None or len(cls) == 0:
                continue
            if not isinstance(cls, list):
                raise ValueError(f"class={cls} in {td}")
            for i in cls:
                if re.search(r"holiday", i, flags=re.I):
                    dt = date(year, month+1, int(get_text(td)))
                    dates.add(dt)
    return dates


def isWorkingHours(dt: datetime, min_hour: float = 16):
    if dt is None:
        return False
    hm = dt.hour + (dt.minute/60)
    if hm == 0 or hm >= min_hour:
        return False
    if dt.weekday() in (5, 6):
        return False
    if dt.date() in get_festivos(dt.year):
        return False
    return True


def un_camel(x: str):
    if x is None or " " in x:
        return x
    if x in (
        "LGTBI",
        "JOBO",
    ):
        return x
    return re.sub(
        r"(?<!^)(?=[A-ZÁÉÍÓÚÜÑ])",
        " ",
        x
    )


KO_IMG = (
    'https://www.circulobellasartes.com/wp-content/plugins/bb-plugin/img/pixel.png',
    'https://www.madrid.es/UnidadesDescentralizadas/DistritoVillaverde/Actividades/Agata/Eventos/ficheros/definitivo_AAFF_Proyecciones_DiadeEuropa%20(2)-001.jpg',
    'https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/Actividades/Conferencias/ficheros/260426_ValorLibro_260x260.jpg',
    'https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/Actividades/Actividades_Adultos/Cine_ActividadesAudiovisuales/ficheros/CineForum_260x260.jpg',
    'https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/Actividades/Actividades_Adultos/Cine_ActividadesAudiovisuales/ficheros/MadridPlat%C3%B3Cine_260.png',
    'https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/Actividades/Actividades_Infantiles_Juveniles/Cine/ficheros/2504_CineForumPerezGaldos_260x260.jpg',
    'https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/Actividades/Actividades_Adultos/Teatro_Performance/ficheros/250429_BuscandoHogar_260x260.jpg',
    'https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/Actividades/Actividades_Adultos/Cine_ActividadesAudiovisuales/ficheros/Cineclub_javierdelatorre_260.jpg',
    'https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/Actividades/Actividades_Adultos/Conferencias/ficheros/Ajam_260x260.jpg',
    'https://www.madrid.es/UnidadesDescentralizadas/DistritoVillaverde/Actividades/ficheros/Bohemios.jpg',
    'https://www.madrid.es/UnidadWeb/Contenidos/Ficheros/TemaCulturaYOcio/Bohemios.jpg',
    'https://www.madrid.es/UnidadWeb/Contenidos/Ficheros/canalcasareloj.png',
    'https://www.casamerica.es/themes/casamerica/images/cabecera_generica.jpg',
    'https://cdn.lacasaencendida.es/storage/39522/conversions/stivijoes-6-adricuerdo-adria?n-cuerdojpg-detail.jpg',
    'https://www.madrid.es/UnidadWeb/UGBBDD/EntidadesYOrganismos/CulturaYOcio/InstalacionesCulturales/CentrosCulturalesMunicipales/CCArganzuela/centrodotacionalArganzuela.png',
    'https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/Actividades/Actividades_Adultos/Cine_ActividadesAudiovisuales/ficheros/Cine_260x260.jpg',
    'https://www.madrid.es/UnidadesDescentralizadas/DistritoRetiro/FICHEROS/FICHEROS%20ACTIVIDADES%20JUNIO/CineVeranoRetiro25-001.jpg',
    'https://entradasfilmoteca.gob.es//Contenido/ImagenesEspectaculos/00_5077/Jazz%20On%20A%20Summer',
    'https://www.madrid.es/UnidadesDescentralizadas/MuseosMunicipales/DepartamentoExposiciones/Actividades/Ciclo%20Cine%20Una%20tarde%20con%20%20Marilyn/Cartel%20Marilyn%20jpg.jpg',
    'https://www.madrid.es/UnidadesDescentralizadas/DistritoRetiro/FICHEROS/FICHEROS%20ACTIVIDADES%20ENERO/18%20enero%20%20CONCIERTO%20Ra%C3%ADzes-001.jpg',
    'https://www.madrid.es/UnidadWeb/UGBBDD/EntidadesYOrganismos/CulturaYOcio/InstalacionesCulturales/CentrosCulturalesMunicipales/CCVillaverde/Ficheros/CentroSocioCult.jpg',
    'https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/Actividades/Cine_Audiovisuales/ficheros/esqueria_260x260.png',
    'https://cdn.tenemosplan.com/tenemosplan/default_image.jpg',
    'https://www.madrid.es/UnidadWeb/UGBBDD/EntidadesYOrganismos/CulturaYOcio/InstalacionesCulturales/CentrosCulturalesMunicipales/CCVillaverde/Ficheros/CSCBohemios.jpg',
    'https://cdn.lacasaencendida.es/storage/40896/conversions/DW5lxtdq8zdVkRJhr4sobjXn1GkQ9Y-metaQ29tcHJlbmRlciA2LmpwZw==--detail.jpg',
    'https://cdn.lacasaencendida.es/storage/40897/conversions/PphsaAqOMYFCAuVfQchpE41782kzoW-metaQ29tcHJlbmRlciA2LmpwZw==--detail.jpg',
    'https://cdn.lacasaencendida.es/storage/40899/conversions/lLuA3U8OV6DsFLdG0s4AnIFgrHPIMo-metaQ29tcHJlbmRlci5qcGc=--detail.jpg',
    'https://cdn.lacasaencendida.es/storage/40900/conversions/GDlCus77F2aLC6INn4vbg5Su2b3F4R-metaQ29tcHJlbmRlci5qcGc=--detail.jpg',
    'https://cdn.lacasaencendida.es/storage/40901/conversions/IsU45QqcuKmr67wp0HOpEAoMsc8kKL-metaQ29tcHJlbmRlci5qcGc=--detail.jpg',
    'https://cdn.lacasaencendida.es/storage/40895/conversions/eEgTqKza8kchV70Ydsqm68WUnTkdOB-metaQ29tcHJlbmRlciA2LmpwZw==--detail.jpg',
    "https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/ActividadesBPM/ProyeccionConciertoDramatizacion/ficheros/CineForum_260x260.jpg",
    "https://www.madrid.es/UnidadesDescentralizadas/Bibliotecas/BibliotecasPublicas/Actividades/Cine_Audiovisuales/ficheros/260425CineIv%C3%A1n_260x260.jpg",
)

KO_MORE = (
    'https://www.semanacienciamadrid.org/',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Moncloa-Aravaca-y-sus-fiestas-de-San-Antonio-de-la-Florida-/?vgnextfmt=default&vgnextoid=ef0959fdefd5e910VgnVCM100000891ecb1aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Programacion-Cultural/?vgnextfmt=default&vgnextoid=5ea6daba65bc4910VgnVCM1000001d4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-culturales-en-el-Espacio-de-Lectura-del-Parque-del-Oeste/?vgnextfmt=default&vgnextoid=7d60dd9d16fe8910VgnVCM100000891ecb1aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/San-Isidro-en-Carabanchel/?vgnextfmt=default&vgnextoid=679e36df97ecd910VgnVCM200000f921e388RCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Dia-del-Libro-en-Retiro/?vgnextfmt=default&vgnextoid=6f75b0c1e0bad910VgnVCM200000f921e388RCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Semana-Santa-en-Arganzuela/?vgnextfmt=default&vgnextoid=7857ab0986d3d910VgnVCM200000f921e388RCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Centro-Dotacional-Integrado-Arganzuela-Angel-del-Rio/?vgnextfmt=default&vgnextoid=0758c4a248991910VgnVCM2000001f4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Centro-Sociocultural-Oporto/?vgnextfmt=default&vgnextoid=e990f36edd371910VgnVCM2000001f4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Centro-Cultural-Casa-del-Reloj/?vgnextfmt=default&vgnextoid=b8ce2420dc891910VgnVCM1000001d4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Centro-Cultural-Fernando-Lazaro-Carreter/?vgnextfmt=default&vgnextoid=25bff36edd371910VgnVCM2000001f4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Programacion-Cultural-Chamberi/?vgnextfmt=default&vgnextoid=5ea6daba65bc4910VgnVCM1000001d4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Espacio-Sociocultural-Marta-Escudero-Diaz-Tejeiro/?vgnextfmt=default&vgnextoid=d7e6b95f6495a910VgnVCM200000f921e388RCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Festividad-de-San-Anton-2026/?vgnextfmt=default&vgnextoid=4ad7b5e5b979b910VgnVCM100000891ecb1aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/44-Semana-de-cine-espanol-de-Carabanchel/?vgnextfmt=default&vgnextoid=626e8c7843cab910VgnVCM200000f921e388RCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Centro-Sociocultural-Bohemios/?vgnextfmt=default&vgnextoid=51dcd15c0bfe4910VgnVCM2000001f4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Aula-Ambiental-La-Cabana-del-Retiro/?vgnextfmt=default&vgnextoid=2f682316c35ba910VgnVCM100000891ecb1aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Centro-Cultural-Casa-de-Vacas/?vgnextfmt=default&vgnextoid=eba1c5a51e2c9910VgnVCM100000891ecb1aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Centro-Cultural-Lavapies/?vgnextfmt=default&vgnextoid=06dec9f1b5902910VgnVCM2000001f4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Centro-Cultural-Clara-del-Rey-Museo-ABC/?vgnextfmt=default&vgnextoid=2eb1b01c7d402910VgnVCM1000001d4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Programacion-cultural-de-febrero-y-marzo/?vgnextfmt=default&vgnextoid=2275dc8de040c910VgnVCM200000f921e388RCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Carnaval-en-Arganzuela/?vgnextfmt=default&vgnextoid=669c11abd940c910VgnVCM100000891ecb1aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/FormularioElectronico/Inicio/Buscador/Visita-Guiada/?vgnextfmt=default&vgnextoid=bd5fc2c8ca51a910VgnVCM100000891ecb1aRCRD&vgnextchannel=7db8fc12aa936610VgnVCM1000008a4a900aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Centro-Cultural-Puerta-de-Toledo/?vgnextfmt=default&vgnextoid=8d42fd00f7902910VgnVCM2000001f4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Actividades-en-el-Centro-Sociocultural-Santa-Petronila/?vgnextfmt=default&vgnextoid=fe7ed15c0bfe4910VgnVCM2000001f4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Talleres-presenciales-ciudades-sostenibles-/?vgnextfmt=default&vgnextoid=d2a0924d36704910VgnVCM2000001f4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Dia-Internacional-de-la-Mujer-en-los-Centros-culturales-de-Arganzuela/?vgnextfmt=default&vgnextoid=17b8a0d40799c910VgnVCM100000891ecb1aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    "https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Dia-Internacional-de-la-Mujer-en-el-Distrito-de-Retiro/?vgnextfmt=default&vgnextoid=54dfcbd2e45eb910VgnVCM100000891ecb1aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD",
    'https://www.madrid.es/portales/munimadrid/es/Inicio/El-Ayuntamiento/Transformacion-Digital/Madrid-Movil/?vgnextchannel=1827d33f92eab810VgnVCM2000001f4a900aRCRD',
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Dia-Internacional-de-la-Mujer-en-los-Centros-Culturales-de-Chamberi/?vgnextfmt=default&vgnextoid=ee8211c990735910VgnVCM1000001d4a900aRCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    "https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Edificio-Sociocultural-Marta-Escudero-Diaz-Tejeiro/?vgnextfmt=default&vgnextoid=d7e6b95f6495a910VgnVCM200000f921e388RCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD",
    'https://www.madrid.es/portales/munimadrid/es/Inicio/Actualidad/Actividades-y-eventos/Semana-Santa-en-Retiro/?vgnextfmt=default&vgnextoid=1fe176133599c910VgnVCM200000f921e388RCRD&vgnextchannel=ca9671ee4a9eb410VgnVCM100000171f5a0aRCRD',
    'https://www.condeduquemadrid.es/actividades/espacio-pom',
    'imccwem.munimadrid.es',
    'youtube.com'
)


def get_query(url: str, strip: bool = False):
    q = urlsplit(url)
    q = parse_qsl(q.query)
    q = dict(q)
    if strip:
        for k, v in list(q.items()):
            if v in (None, ""):
                del q[k]
    return q


def parse_obj(
    obj,
    compact: bool,
    rm_key: tuple[str, ...] = None,
    re_parse: Optional[Callable[[Any], Any]] = None,
    keep_re_parse_none: Optional[bool] = False
):
    if rm_key is None:
        rm_key = tuple()
    if getattr(obj, "_asdict", None) is not None:
        obj = obj._asdict()
    if isinstance(obj, Enum):
        return obj.name
    if isinstance(obj, MappingProxyType):
        obj = dict(obj)
    if is_dataclass(obj):
        obj = asdict(obj)
    if isinstance(obj, (list, tuple, set)):
        obj = list(map(lambda x: parse_obj(
            x,
            compact,
            rm_key,
            re_parse=re_parse,
            keep_re_parse_none=keep_re_parse_none
        ), obj))
    if isinstance(obj, dict):
        obj = {k: parse_obj(
            v,
            compact,
            rm_key,
            re_parse=re_parse,
            keep_re_parse_none=keep_re_parse_none
        ) for k, v in obj.items()}
    if isinstance(obj, dict):
        obj = {k: v for k, v in obj.items() if k not in rm_key}
    if compact:
        if isinstance(obj, str):
            obj = obj.strip()
        if isinstance(obj, list):
            obj = [a for a in obj if a is not None]
        if isinstance(obj, dict):
            obj = {k: v for k, v in obj.items() if v is not None}
        if isinstance(obj, (list, dict, str)) and len(obj) == 0:
            return None
    if re_parse is not None:
        new_obj = re_parse(obj)
        if new_obj is not None or keep_re_parse_none is True:
            return new_obj
    return obj


def find_cp(s: str):
    cp: set[int] = set()
    for s_c in re.findall(r"\d+", s or ''):
        if len(s_c) != 5:
            continue
        c = int(s_c)
        if (c >= 28000 and c <= 28999) or c in (
            11403,
            8241,
        ):
            cp.add(c)
    if len(cp) == 1:
        return cp.pop()
