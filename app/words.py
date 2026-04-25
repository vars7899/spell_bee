import random

WORD_DB = {
    "Fruits": {
        "Beginner":      ["apple","mango", "grape", "lime", "plum", "fig", "date", "pear", "kiwi", "peach", "melon", "berry"],
        "Intermediate":  ["papaya", "guava", "lychee", "quince", "cherry", "lemon", "orange", "banana", "apricot", "coconut", "avocado", "passion"],
        "Advanced":      ["persimmon", "pomegranate", "starfruit", "tamarind", "kumquat", "jackfruit", "boysenberry", "cherimoya", "feijoa", "loganberry", "nectarine", "tangerine"],
    },
    "Animals": {
        "Beginner":      ["cat", "dog", "cow", "hen", "pig", "ant", "bee", "bat", "fox", "elk", "ram", "gnu"],
        "Intermediate":  ["eagle", "tiger", "shark", "koala", "panda", "bison", "llama", "moose", "otter", "robin", "finch", "gecko"],
        "Advanced":      ["platypus", "orangutan", "armadillo", "chameleon", "wolverine", "capybara", "chinchilla", "albatross", "anaconda", "salamander", "pterodactyl", "cuttlefish"],
    },
    "Technology": {
        "Beginner":      ["byte", "chip", "wifi", "code", "data", "app", "web", "port", "disk", "file", "icon", "link"],
        "Intermediate":  ["kernel", "server", "router", "python", "binary", "cursor", "syntax", "module", "buffer", "socket", "docker", "branch"],
        "Advanced":      ["kubernetes", "recursion", "polymorphism", "abstraction", "cryptography", "idempotent", "microservice", "semaphore", "heuristic", "middleware", "serialization", "encapsulation"],
    },
    "Medical": {
        "Beginner":      ["vein", "bone", "lung", "skin", "germ", "dose", "diet", "pain", "rash", "cyst", "scar", "clot"],
        "Intermediate":  ["plasma", "mucous", "cornea", "artery", "thymus", "spleen", "enzyme", "insulin", "neuron", "pollen", "biopsy", "suture"],
        "Advanced":      ["hematology", "myocardial", "thrombosis", "rheumatoid", "osteoporosis", "carcinoma", "leukocyte", "peritoneum", "neurological", "hypertension", "anesthesia", "pharmaceutical"],
    },
    "Geography": {
        "Beginner":      ["lake", "hill", "cape", "gulf", "peak", "cave", "dune", "reef", "fjord", "mesa", "vale", "cove"],
        "Intermediate":  ["canyon", "tundra", "savanna", "lagoon", "plateau", "steppe", "geyser", "delta", "alpine", "tropics", "monsoon", "equator"],
        "Advanced":      ["archipelago", "atolls", "peninsula", "lithosphere", "stratosphere", "permafrost", "Himalayas", "Mediterranean", "Caribbean", "Appalachian", "Saharan", "subtropical"],
    },
    "Everyday": {
        "Beginner":      ["book", "shoe", "lamp", "door", "fork", "soap", "belt", "coat", "ring", "cup", "pen", "bag"],
        "Intermediate":  ["mirror", "pillow", "carpet", "candle", "basket", "ladder", "whistle", "curtain", "blanket", "cabinet", "lantern", "cushion"],
        "Advanced":      ["chandelier", "paraphernalia", "convenience", "surveillance", "embellishment", "miscellaneous", "perseverance", "equilibrium", "pharmaceutical", "infrastructure", "reconnaissance", "consequently"],
    },
}


def get_words(genre: str, level: str, limit: int) -> list[str]:
    pool = WORD_DB.get(genre, WORD_DB["Everyday"]).get(level, [])

    if not pool:
        pool = WORD_DB["Everyday"]["Beginner"]
        
    shuffled = pool[:]
    random.shuffle(shuffled)

    while len(shuffled) < limit:
        extra = pool[:]
        random.shuffle(extra)
        shuffled.extend(extra)

    return shuffled[:limit]