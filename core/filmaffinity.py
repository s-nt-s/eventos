from core.web import buildSoup
from bs4 import Tag
import re
import cloudscraper
import logging
from urllib.parse import quote
from functools import cache


logger = logging.getLogger(__name__)

re_sp = re.compile(r"\s+")

FM_SCRAPER = cloudscraper.create_scraper()


class FilmAffinityError(ValueError):
    pass


def _get_soup(url: str):
    soup = buildSoup(url, FM_SCRAPER.get(url).text)
    title_none = "not title found"
    txt = get_text(soup.select_one("title")) or title_none
    if txt.lower() in (title_none, "too many request", ):
        raise FilmAffinityError(txt)
    return soup


def get_text(n: Tag | None) -> str | None:
    if not isinstance(n, Tag):
        return None
    txt = re_sp.sub(" ", n.get_text()).strip()
    if len(txt) == 0:
        return None
    return txt


def _gap_year(y: int | tuple[int, ...]):
    if isinstance(y, int):
        return (None, y-1, y, y+1)
    gap: set[int] = set()
    for x in y:
        gap.update(_gap_year(x))
    gap.discard(None)
    return (None, ) + tuple(sorted(gap))


def _is_match(literals: tuple[str, ...], *args):
    rgs: list[re.Pattern] = []
    for a in args:
        if isinstance(a, re.Pattern):
            rgs.append(a)
            continue
        if a in literals:
            return True
    for rg in rgs:
        for t in literals:
            if rg.search(t):
                return True
    return False


class FilmAffinityApi:
    ACTIVE = True

    @staticmethod
    def fast_search(year: int, *titles: str):
        if not isinstance(year, int):
            year = None
        if len(titles) == 0:
            return None
        TITLES = (
            (132739, 2025, "Sorda"),
            (411856, 1963, "El verdugo", "El Verdugo"),
            (513636, 1962, "Matar a un ruiseñor"),
            (126406, 2024, "Una cabeza en la pared"),
            (999902, 1996, "El perro del hortelano"),
            (963150, 2025, "La furia"),
            (957271, 2025, "Decorado"),
            (309861, 2025, "La cena"),
            (206795, 2005, "Last Days"),
            (252377, 1977, "Informe general"),
            (684913, 2015, "Informe general II. El nuevo rapto de Europa"),
            (985323, 2010, "Seguir siendo"),
            (778097, 1975, "Welfare"),
            (207758, 2019, "Ema"),
            (235758, 2025, "Karla"),
            (397329, 2025, "El canto de las manos"),
            (295517, 2025, "La lucha"),
            (435198, 2026, "Tres mujeres"),
            (154374, 2025, "La buena hija"),
            (502795, 2024, "La semilla de la higuera sagrada"),
            (968717, 2025, "Mit hasan in gaza"),
            (435869, 1953, "Bienvenido Mr. Marshall"),
            (669924, 1927, "El gato y el canario"),
            (591219, 2026, "El canto de las mariposas"),
            (963958, 2024, "Jugar con fuego"),
            (750980, 2024, "On falling"),
            (821116, 2025, "Madrid, ext"),
            (795317, 2017, "La familia"),
            (304206, 2025, "Océano con David Attenborough"),
            (392601, 2026, "Crías"),
            (922810, 2024, re.compile(r"Como agua para chocolate\b.*(temporada|[Ee]pisodio)")),
            (588169, 2025, re.compile(r"Cometierra\b.*(temporada|[Ee]pisodio)")),
            (122104, 2024, "La cocina"),
            (493116, 2026, "Yo no moriré de amor"),
            (920164, 1937, "Stella Dallas"),
            (265442, 2024, "Los Cayucos de Kayar"),
            (394043, 2024, "Disonancia"),
            (616533, 2025, "Refugiados climáticos: un desafío global"),
            (130415, 2015, "Escalera arriba"),
            (496314, 2026, re.compile(r"\bIván & Hadoum\b")),
            (502671, 2026, "Dos días"),
            (224463, 1933, "Tú eres mío"),
            (720686, 1932, "El Expreso de Shanghai"),
            (270791, 2025, "El secreto de Portera", "El secreto de Alberto Portera"),
            (701076, 2022, "La semilla"),
            (118850, 2026, "Home Stories"),
            (983329, 2026, "No Mercy"),
            (956467, 2026, "El sueño americano"),
            #(227540, 2022, re.compile(r"\bAs Bestas\b")),
            (842054, 1975, re.compile(r"\bJeanne Dielman\b.*\b(Bruxelles|Bruselas)\b")),
            (932476, 1999, "Matrix"),
            (764207, 2025, "Votemos"),
            (540624, 2025, "El secreto del orfebre"),
            (221256, 2024, "Por todo lo alto"),
            (793818, 2024, "Marco"),
            (386839, 2025, "El príncipe de Nanawa"),
            (576456, 2014, "El recuerdo de Marnie"),
            (249352, 2024, re.compile("La habitaci[oó]n de al lado", flags=re.I)),
            (919132, 2024, "Mariposas Negras"),
            (169592, 2025, re.compile(r"\bAs estaçoes\b")),
            (170495, 2026, "Aminetu"),
            (789723, 2026, "Backrooms", re.compile(r"Backrooms[\.:\s]*Liquidaci[oó]n total", flags=re.I)),
            (158471, 2026, "Viva"),
            (365421, 2025, re.compile(r"Flamingos\b.*\bLa vida despu[eé]s del meteorito")),
            (571201, 2024, "Fanon"),
            (144050, 2025, "En el camino"),
            (822006, 2021, "Canta 2"),
            (486640, 2018, "Bohemian Rhapsdy"),
            (925667, 2025, "La copia perfecta"),
            (753623, 2024, "Wicked"),
            (665782, 2025, "A la cara"),
            (689956, 2016, "La La Land"),
            (336014, 2008, "Mamma Mía!"),
            (255392, 2001, re.compile(r"Moul[ií]n Rouge")),
            (584300, 2025, "Los domingos"),
            (169465, 2025, "Incontrolable"),
            (699169, 2025, "Los pecadores"),
            (650623, 2026, "México 86"),
            (445332, 2026, "Corredora"),
            (501691, 2024, re.compile(r"Furiosa\b.*\bSaga Mad *Max", flags=re.I)),
            (466193, 2025, "Mudanza"),
            (982762, 1978, "Girlfriends"),
            (632827, 2025, "Canciller, el templo del rock"),
            (417915, 2025, "Cecilia Bartolomé: Tan lluny, tan prop"),
            (614431, 2025, "Back in Time!"),
            (508748, 2025, "Este cuerpo mío"),
            (380603, 2026, "Herencia"),
            (644313, 1974, "A Bigger Splash"),
            (757742, 2001, "La ciénaga"),
            (425836, 1977, "La piscina"),
            (167195, 1969, "La piscina"),
            (754641, 2025, "Omaha"),
            (144113, 1988, "Akira"),
            (352798, 2025, "El mensaje"),
            (546833, 2026, "La Odisea", "La odisea"),
            (841956, 2026, "Vaiana"),
            (437038, 2026, "Spider-Man: Brand New Day"),
            (136154, 2008, re.compile(r"ANTIFA[\:\.\-\s]+Cazadores de skins", flags=re.I)),
            (964408, 2026, "9 lunas"),
            (872269, 2025, "Forastera"),
            (268103, 2026, "Cronos"),
            (832198, 2013, "Begin Again"),
            (215793, 2026, "La constelación del perro"),
            (113777, 2026, "Hermanos"),
            (669035, 1986, "Terciopelo azul"),
            (111829, 2025, "Nuestra tierra"),
            (221866, 2026, "El nido"),
            (417100, 2025, "Bad Apples"),
            (455824, 1957, "La patrulla de la muerte"),
            (905325, 2026, "La casa de las mujeres"),
            (287878, 1981, "Función de noche"),
            (210575, 2003, "La ciudad del arco iris"),
            (287641, 2017, "Ruibal, por libre"),
            (780388, 2026, "Enlorquecido"),
            (840421, 1995, "Fallen angels"),
            (169134, 1972, "Lejos de los árboles"),
            (207417, 2026, "La deriva"),
            (661530, 2025, "Los sueños que compartimos"),
            (837486, 2026, "Salen las lobas"),
            (936040, 2026, re.compile(r"^El casitllo\b.*\bcap[íi]tulo.*", flags=re.I)),
            (435198, 2026, "Tres mujeres"),
            (889276, 2022, 'A Date in Minsk'),
            (873815, 2025, "A nadie le importas"),
            (331187, 2026, "La maleta"),
            (503965, 2026, "Ceniza en la boca"),
            (554234, 2026, "La invitación"),
            (805989, 1971, "Los demonios"),
            (732367, 2025, "Sus hijos"),
            (955529, 2014, "Fermín", re.compile(r"Ferm[ií]n,? glorias del tango", flags=re.I)),
            (377115, 2024, "Parkour en gaza"),
            (172492, 2026, "La vida de una mujer"),
            (294646, 1976, "¿Quién puede matar a un niño?"),
            (983581, 2025, "Cinco segundos"),
            (605590, 2025, "Palestina 36"),
            (105520, 2026, "Naza"),
            (412357, 1998, "Very bad things"),
            (106098, 1974, "La matanza de texas"),
            (965831, 2026, "Durmiendo con lobos"),
            (262496, 2026, "Hijas del bosque"),
            (761467, 2026, "Hope"),
            (815184, 2022, "Smog en tu corazón"),
            (714780, 1960, "Fuefuki River"),
            (404230, 2023, "The Urgency of Death"),
            (388007, 2000, "Invasión Travesti"),
            (617459, 2026, "In the sentimental Lugo"),
            (757010, 2025, "Mi hermana Bertille"),
            (200456, 2026, "The Beast", "The beast"),
            (380303, 2025, "Deux femmes en or"),
            (478455, 2026, "Mecenaten", "The Patron"),
            (558804, 2026, "Se busca"),
            (797481, 2026, "El deshielo"),
            (450543, 2006, "Wholetrain", "Wholetrain (D)"),
            (805086, 1986, "El tres de copas"),
            (247502, 2026, "El director"),
            (398786, 2023, re.compile(r"Wann wird es wieder so, wie es nie war", flags=re.I)),
            (895672, 1961, "Plácido"),
            (688244, 2025, "La carn", "La Carn"),
            (386068, 2026, "Los azules del cristal"),
            (800589, 2026, "Bosque arriba en la montaña"),
            (607877, 2025, "La isla de amrum"),
            (897230, 2026, "Jaleos"),
            (223018, 2026, "El ser querido"),
            (446084, 2026, "Simulacro"),
            (315386, 2026, "Matrimonio con sabor a naranja", "Mariage au goût d'orange", "Orange Flavor Wedding"),
            (581346, 2026, "Sanguine"),
            (523850, 2026, "Virginia woolfs, noche y dia", "Virginia woolfs: Noche y dia"),
            (694578, 2026, "Donde nadie mira"),
            (354308, 1932, "La belle marinière"),
            (586378, 2024, "No soy yo", "C'est pas moi"),
            (173897, 2024, "Estela"),
            (421334, 2004, re.compile(r"\bPusher (II|2)\b"),),
            (983157, 2005, re.compile(r"\bPusher (III|3)\b"),),
            (353998, 2025, "Los Cangrejos"),
            (879542, 2026, "El drama", "The drama"),
            (288774, 2025, "No hay otra opción"),
            (380589, 2025, "Marty supreme"),
            (497823, 2026, "Soy Mario"),
            (631261, 2026, "Ghost in the Machine"),
            (386068, 2025, "Los azules de cristal"),
            (180963, 2026, "Wicker"),
            (676227, 2026, "Sacamantecas"),
            (523710, 1982, "Angustia en el hospital central"),
            (393947, 2017, "Somniloquies"),
            (823050, 2012, "Las aventuras de tadeo jones", "Las aventuras de Tadeo Jones"),
            (311097, 2026, "Hoxe e o resto do mundo"),
            (760550, 2026, "La gran fiesta del cine"),
            (418063, 2022, "De Humani Corporis Fabrica", "De humani corporis fabrica"),
            (105638, 2025, "Un eclipse y el caos"),
            (425773, 2012, "Leviathan"),
            (825936, 2026, "Eight Bridges"),
            (361088, 2025, "Little Boy"),
            (635674, 2026, "Kiro"),
            (496269, 2026, "Tekenchu, el ritual de los nahuales"),
            (443373, 2009, "Sweetgrass", "Hierba de búfalo"),
            (398328, 2023, "We Are Fugazi from Washington, D.C."),
            (210175, 2025, "Little amélie"),
            (902696, 2025, "Pon tu alma en la mano y anda"),
            (118363, 2024, "Llévate mis amores"),
            (129957, 2020, "Las mil y una"),
            (585133, 2026, "Pedro en el país"),
            (861662, 2026, "Inhumanus: animal libre", "Inhumanus: Animal libre"),
            (734485, 2026, "El mal padre"),
            (947062, (2026, 2024), "Iron Boy"),
            (941297, 2026, "Rose"),
            (641249, 2025, "Juana"),
            (713191, 1981, "La posesión"),
            (812894, 2026, "Fatherland"),
            (846837, 2026, "O Filho da Puta", "Son of a Bitch"),
            (811234, (2026, 2023), "Mu-Ki-Ra"),
            (906872, 2026, "La Violinista", "La violinista"),
            (875260, 2026, "Hermanas"),
            (363494, 1997, "Nowhere"),
            (360396, 2025, "Good Home", "Dom dobry", " Hogar dulce hogar"),
            (273375, 2024, "Memoria implacable", "Marichi Tukulpan"),
            (594641, 2025, "Ministranci", "Los monaguillos"),
            (473842, 2023, "Cadiz Madrid", "Cádiz - Madriz"),
            (172115, 2018, "Cold War"),
            (152208, 2025, "Loss of Balance", "Utrata równowagi", "Pérdida de equilibrio"),
            (512484, 2026, "El pez que fuma"),
            (119599, 2023, "Los que se quedan"),
            (937270, 1986, "Dentro del laberinto"),
            (393847, 2003, "Cuídate de mí"),
            (757838, 2026, "You Can See Everything (Puedes verlo todo)", "You Can See Everything", "Puedes verlo todo"),
        )
        need_year: set[int] = {425836, 167195}
        for k, y, *tt in TITLES:
            if k in need_year and year is None:
                continue
            if year not in _gap_year(y):
                continue
            if _is_match(titles, *tt):
                return k

    @staticmethod
    @cache
    def search(year: int, *titles: str):
        k = FilmAffinityApi.fast_search(year, *titles)
        if k is not None:
            return k
        if not FilmAffinityApi.ACTIVE:
            return None
        if len(titles) > 1 and year is None:
            return None
        try:
            ids: set[int] = set()
            for title in titles:
                url = "https://www.filmaffinity.com/es/search.php?stype=title&em=1&stext="+quote(title)
                soup = _get_soup(url)
                link = soup.select_one('link[rel="alternate"][hreflang="es"][href]')
                _id_ = FilmAffinityApi.__extract_id_from_link(link)
                if _id_:
                    if year is None and len(titles) == 1:
                        logger.debug(f"FilmAffinityApi.search = {_id_} = {titles[0]}")
                        return _id_
                    yr = FilmAffinityApi.__get_year(soup)
                    if yr == year:
                        ids.add(_id_)
                for div in soup.select("div.searchres div.card-body"):
                    span = get_text(div.select_one("span.mc-year"))
                    if span is None or int(span) != year:
                        continue
                    link = div.select_one("a[href]")
                    _id_ = FilmAffinityApi.__extract_id_from_link(link)
                    if _id_:
                        ids.add(_id_)
            logger.debug(f"FilmAffinityApi.search = {tuple(sorted(ids))} = {year} + {titles}")
            if len(ids) == 1:
                return ids.pop()
        except FilmAffinityError as e:
            logger.critical(f"Error fetching film {year} {titles}: {e}")
            FilmAffinityApi.ACTIVE = False
            return None

    @staticmethod
    def __get_year(soup: Tag) -> str:
        y = get_text(soup.select_one("dd[itemprop='datePublished'], span[itemprop='datePublished']"))
        if y and y.isdecimal():
            return int(y)

    @staticmethod
    def __extract_id_from_link(a: Tag):
        if a is None:
            return None
        href = a.attrs.get("href")
        if not isinstance(href, str):
            return None
        m = re.search(r"/film(\d+)\.html$", href)
        if m is None:
            return None
        return int(m.group(1))
