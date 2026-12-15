import sqlite3
import os
from dataclasses import dataclass, field
from array import array # memory efficient "C-style" arrays for match index at 4-bytes per stored number
# import fugashi # moved to db creation
# import pykakasi # moved to db creation
# import re # for regex (not used yet)
from xml_extraction_unicode import joinOCRChar, tokenizeTriplet
from old_forms import oldSpellings

# Hard-coded, from directory of parent folder names
newspapers = {"jan" : "jan_NichibeiShinbun_Japanese American News",
            "kam": "kam_KashuMainichShinbun_The Japan California Daily News",
            "nwd" : "nwd_ShinSekai_The New World Daily News",
            "nws" : "nws_ShinSekai Asahi_The New World Sun",
            "tnj" : "tnj_Nippu Jiji",
            "tnw" : "tnw_ShinSekai_The New World"}

sentenceEnd = ".。?!！"

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(SCRIPT_DIR,"test_newspaper_vers1.db")

# Filters determine which pages of entire database to search
@dataclass
class SearchFilters:
    startYear: int # required specificity
    endYear: int # required specificity
    sourceList: list = field(default_factory=list) # Automatically creates new list for each SearchFilters obj
    minConfidence: float = 0.0 # defaults to 0.0

# Options determine how phrases are matched to the selected pages
@dataclass
class SearchOptions:
    exact: bool = False # True = match written form; False = match any reading form
    sensitive: bool = False # True = case sensitive

@dataclass
class Phrase:
    surface: list # tokens as written raw, ["二世"]
    roma: list # romanized tokens, position aligned

# 4 byte unsigned integers can store page ids and token positions up to ~4 billion
assert array('I').itemsize >= 4, "this device platform's unsigned int is too small for MatchIndex" # Windows, Mac, and Linux should all pass
# identifiers for each search wrapped in a single tuple, inputs that affect which matches exist, or orders, are included
# MatchIndex.isFor() compares these as keys, to verify the search matches the settings used to build the index
# tuples are immutable so they're hashable, so this function doubles as search-index safety and key generation
def matchKey(phrase, filters, options):
    return (tuple(phrase.surface), tuple(phrase.roma), # convert lists to hashable tuples
            filters.startYear, filters.endYear,
            tuple(sorted(set(filters.sourceList))), # sort to unify any order when typed in, and set to remove duplicates
            filters.minConfidence,
            options.exact, options.sensitive)

# every match of a search (phrase + filters + options) transiently stored as two position-aligned arrays
# match number n lives at pageIds[n] and tokenIdx[n] to mark which page and where on that page, in iterMatches order
# index number n thus matches the offset of getSentences
@dataclass
class MatchIndex:
    key: tuple # matchKey() of the search this index was built for
    phraseLen: int # Length of phrase's tokens, which we use for extracting out matched tokens out of a page
    pageIds: array = field(default_factory=lambda: array('I')) # page id of each match
    tokenIdx: array = field(default_factory=lambda: array('I')) # token position of each match in that page
    writtenCounts: dict = field(default_factory=dict) # stored as written form : count, only filled if built with tallyWritten = True (broad + insensitive pre-scan)

    # more convenient handling
    # NOTE: this means "if index" checks return false on an existing but empty index; so use, "if index is None" instead for inexistence checks
    def __len__(self):
        return len(self.pageIds)

    # returns True if this index was built for this specific blend of phrase, filters, and options
    def isFor(self, phrase, filters, options):
        return self.key == matchKey(phrase, filters, options)

# if tokens contain quotation marks, double it to make it SQL safe for querying
def ftsPhrase(tokens):
    return '"' + ' '.join(token.replace('"', '""') for token in tokens) + '"'

# returns the start indices where phrase is found in tokens
# only checks for entire phrase once first token of phrase matches current checked index
def phraseScanner(tokens, phrase):
    start = phrase[0] # first phrase token, use to qualify when to actually create a scanning slice
    found = [] # all indices that are the start of a fully matching phrase found in tokens
    for i in range(len(tokens)):
        if tokens[i] == start and tokens[i:i + len(phrase)] == phrase:
            found.append(i)
    return found

def lowercaseEach(tokens):
    return [token.lower() for token in tokens]

def parsePhrase(text):
    surface, kana, roma = tokenizeTriplet(text)
    if not surface:
        return None # no searchable tokens
    return Phrase(surface=surface, roma=roma)

# converts to old spellings of the actual written text from the database, most common first
# returns [(spelling, pages)] over the whole archive; via index lookup, no page scanning
# currently oldSpellings is imported in case of a rebuild that replaces this approach
def findOldForms(connection, text):
    found = []
    for spelling in oldSpellings(text):
        variant = parsePhrase(spelling)
        if variant is None:
            continue
        pages = connection.execute("SELECT COUNT(*) FROM pages_fts WHERE tokenizedText MATCH ?", [ftsPhrase(variant.surface)]).fetchone()[0]
        if pages:
            found.append((spelling, pages))
    return sorted(found, key=lambda pair: pair[1], reverse=True)

# General database overview for sense of scale
def getOverview(connection):
    totalPages = connection.execute("SELECT COUNT(*) FROM pages").fetchone()[0] # one off query safe to use connection shortcut
    papers = [row[0] for row in connection.execute("SELECT DISTINCT newspaper FROM pages")]
    first, last = connection.execute("SELECT MIN(date), MAX(date) FROM pages").fetchone()
    return {"totalPages" : totalPages, "newspapers" : papers, "firstDate" : first, "lastDate" : last}


# search romanized text for pages that contain the phrase and then aggregate by year; later will parse qualified pages to find exact indices and their writing to print out
def getYearHistogram(connection, phrase, filters):
    where, parameters = buildFilters(filters)
    rows = connection.execute(f"""SELECT SUBSTR(date, 1, 4) as year, COUNT(*)
            FROM pages_fts f JOIN pages p ON f.rowid = p.id
            WHERE f.tokenizedRoma MATCH ? AND {where}
            GROUP BY year
            ORDER BY year ASC""", [ftsPhrase(phrase.roma)] + parameters)
    return rows.fetchall()

# Go through the FTS qualified pages to count true occurrences
# match indices using the romanized tokens, and then read paired surface tokens at those indices
# this allows for broadband search and specific written form counts, without fugashi or pykakasi runs
# options: broad + case-insensitive
def getOccurrenceCounts(connection, phrase, filters):
    where, parameters = buildFilters(filters)
    rows = connection.execute(f"""SELECT p.tokenizedText, p.tokenizedRoma
                                  FROM pages p JOIN pages_fts f ON p.id = f.rowid
                                  WHERE f.tokenizedRoma MATCH ? AND {where}""",
                                  [ftsPhrase(phrase.roma)] + parameters)
    counts = {}
    scanPhrase = lowercaseEach(phrase.roma)
    phraseLen = len(phrase.surface)
    for surfaceText, romaText in rows: # load rows of pages one at a time to manually search for occurrences
        surfaceTokens = surfaceText.split()
        scanTokens = lowercaseEach(romaText.split())
        for i in phraseScanner(scanTokens, scanPhrase):
            written = ' '.join(surfaceTokens[i:i + phraseLen])
            counts[written] = counts.get(written, 0) + 1
    return counts

# CLI functions below contain input() and print()

# Do bilingual phrase search, so inputs can be in romaji or kanji, with case-sensitivity choice
# inputs can be kanji, kana, romaji, or English
# searching romaji or English just searches the input as typed without conversions
def askPhrase():
    rawPhrase = input("what phrase or term are you searching for? ") # phrase = "明治" # example single token kanji phrase
    phrase = parsePhrase(rawPhrase)
    if phrase is None:
        print(f"{rawPhrase} has no searchable tokens")
        return None
    # Need to take phrase, run it through tokenized Roma first to get superset's indices
    # tokenized Roma -> total hits from superset of romanized text
    # tokenizedText at the SAME index -> map of original text char : hit count
    # tokenizedText is also used to still do total occurrence count of EXACT phrase if desired
    print(f"phrase received: {rawPhrase}")
    print(f"phrase tokens = {phrase.surface} : romanized reading = {phrase.roma}")
    # pages row = (0:id, 1:filePath, 2:newspaper, 3:date, 4:pageNumber, 5:pageConfidence, 6:OCRSoftware, 7:text, 8:tokenizedText, 9:tokenizedKana, 10:tokenizedRoma)
    # fts row = (0:id, 1:tokenizedText, 2:tokenizedRoma)
    return phrase

# General database overview for sense of scale
def showOverview(overview):
    print(f"Total pages = {overview['totalPages']}")
    print(f"Newspapers = {overview['newspapers']}")
    print(f"Date range = {overview['firstDate']} to {overview['lastDate']}")

# Histogram counts are romaji-based FTS
def showHistogram(rows):
    print(f"\nFTS page count search: {sum(count for year, count in rows)} results") # drop the years since we just want total page count
    print("FTS page frequency search results:")
    for year, count in rows:
        print(f"Year {year}: {count} page appearances")

def showCounts(counts, phrase):
    print(f"\n{sum(counts.values())} total appearances of shared case insensitive romanized text")
    for written, n in counts.items():
        print(f"{written}: {n}")
    print(f"{counts.get(' '.join(phrase.surface), 0)} total appearances matched your exact input (case and transliteration sensitive)")

# Heads up that old forms may exist for the inputted phrase(s)
def showOldForms(connection, phrase):
    typed = ''.join(phrase.surface)
    found = findOldForms(connection, typed)
    if found:
        print(f"\nNote: {typed} has old written forms in this database (whole archive, before applying filters):")
        for spelling, pages in found:
            print(f" {spelling} : {pages} pages")
        print("Your current search may miss them. To see one, start a new search for those characters and select E (exact).\n")

# Refine search results
def askFilters():
    while True:
        dateRange = input("Type in a date range in the form XXXX-XXXX: ")
        startYear, endYear = dateRange[0:4], dateRange[5:] # TODO: needs more specificity for edge cases later
        if len(dateRange) == 9 and startYear.isdigit() and endYear.isdigit():
            if int(startYear) <= int(endYear):
                break
            print("start year must not be after end year, try again")
            continue
        print("incorrect date format, try again")
    startYear, endYear = int(startYear), int(endYear)

    print("Options for newspapers are: jan, kam, nwd, nws, tnj, tnw") # Hard-coded these values, can extract from UNIQUE values of 'newspaper' column in pages table
    sourceRange = input("Select newspapers if you'd like to filter them: {X Y Z... | '' } ").split()
    while any (n not in newspapers for n in sourceRange):
        print("input must be whitespace separated newspapers")
        sourceRange = input("Select newspapers if you'd like to filter them: {X Y Z...} ").split()
    sourceList = []
    for newspaper in sourceRange:
        sourceList.append(newspapers[newspaper])

    while True:
        pageConfidence = input("Select minimum page confidence 0 <= X <= 1.000 or blank for 0: ")
        try:
            pageConfidence = float(pageConfidence) if pageConfidence else 0.0
        except ValueError:
            print("That's not a number, try again")
            continue
        if 0 <= pageConfidence <= 1:
            break
        print("please check input inclusivity between 0 and 1")
    return SearchFilters(startYear, endYear, sourceList, pageConfidence)

def askOptions():
    exact = input("Transliteration Modes: { B = broad, any written form | E = exact, match spelling exactly} ")
    while exact not in ("B", "E"):
        print("input must be B or E, try again")
        exact = input("Transliteration Modes: { B = broad, any written form | E = exact, match spelling exactly} ")
    exact = (exact == "E")

    sensitive = input("Would you like to match case-sensitively? { Y | N } ")
    while (sensitive != "Y" and sensitive != "N"):
        print("input must be a single character, try again")
        sensitive = input("Would you like to match case-sensitively? { Y | N } ")
    sensitive = (sensitive == "Y")
    return SearchOptions(exact, sensitive)

def askIndex(total):
    prompt = f"{total} matches. Type in the numerical index (0 to {total - 1}) of the sentence you'd like to see the phrase used in: "
    idx = input(prompt)
    while not (idx.isdecimal() and int(idx) < total): # Enforces not superscript numbers, negatives, or anything out of bounds
        print(f"input must be an integer from 0 to {total - 1}, try again")
        idx = input(prompt)
    return int(idx)

# Another: show a different match from the same search (re-using the index)
# Continue: start a new search
def askContinue(allowAnother=False):
    choices = ("Another", "Continue", "Exit") if allowAnother else ("Continue", "Exit")
    while True:
        answer = input("{ " + " | ".join(choices) + " }: ")
        if answer in (choices):
            return answer
        print(f"Answer must be {', '.join(choices[:-1])} or {choices[-1]}, try again") # grabs all up to last item which is always Exit, and then adds "or Exit" to end of whatever list

# handle SQL filters
def buildFilters(filters): # startYear, endYear, sourceList, minConfidence
    clauses = ["CAST(SUBSTR(p.date, 1, 4) AS INTEGER) BETWEEN ? AND ?"]
    parameters = [filters.startYear, filters.endYear]
    if filters.minConfidence > 0:
        clauses.append("p.pageConfidence >= ?")
        parameters.append(filters.minConfidence)
    if filters.sourceList: # Empty list would mean include all newspapers
        clauses.append(f"p.newspaper IN ({','.join('?' * len(filters.sourceList))})")
        parameters.extend(filters.sourceList)
    return " AND ".join(clauses), parameters

# page by page SQL query matching, generator will pause and yields all matches that users can decide to keep
def iterMatches(connection, phrase, filters, options):
    matchColumn = "tokenizedText" if options.exact else "tokenizedRoma" # broad mode uses superset of roma column; exact mode uses raw text matching
    wantPhrase = phrase.surface if options.exact else phrase.roma
    matchPhrase = wantPhrase if options.sensitive else lowercaseEach(wantPhrase)
    where, parameters = buildFilters(filters)
    keys = connection.execute(f"""SELECT p.id, p.date
                                  FROM pages p JOIN pages_fts f ON p.id = f.rowid
                                  WHERE f.{matchColumn} MATCH ? AND {where}
                                  ORDER BY p.date, p.id""", [ftsPhrase(wantPhrase)] + parameters)
    fetchMatchText = f"SELECT {matchColumn} FROM pages WHERE id = ?" # to read only the raw OR roma column based on what we match against
    for (pageId, date) in keys: # unpack the iterable cursor with tuple
        matchTokens = connection.execute(fetchMatchText, [pageId]).fetchone()[0].split() # fetch the tokens for our phrase to match against, still don't touch text during previous full page-list sort query
        if not options.sensitive:
            matchTokens = lowercaseEach(matchTokens) # Only affects English letters, Japanese characters unaffected
        for i in phraseScanner(matchTokens, matchPhrase):
            yield pageId, i, date # displayed text is fetched later, only for shown pages

# sentence bounding that contains the desired matched sentence tokens
def extractSentence(surfaceTokens, i, phraseLen):
    # lI scans left until reaches beginning of page or the end of the last sentence
    # rI scans right from the end of the found phrase until reaches the end of page or the start of the this sentence 
    left = []
    lI = i - 1
    while lI >= 0 and surfaceTokens[lI] not in sentenceEnd: # fugashi tokenizes punctuation by itself
        left.append(surfaceTokens[lI])
        lI -= 1
    sentence = left[::-1] # reverse sentence because we scanned from right to left
    sentence.extend(surfaceTokens[i:i + phraseLen]) # add each token of the query phrase directly
    rI = i + phraseLen
    while rI < len(surfaceTokens):
        sentence.append(surfaceTokens[rI])
        if surfaceTokens[rI] in sentenceEnd: # TODO: research more end of sentence punctuation
            if rI + 1 >= len(surfaceTokens) or surfaceTokens[rI + 1] not in sentenceEnd:
                break # get all consecutive ending punctuation before breaking out of the sentence 
        rI += 1
    return sentence

# counts every match by reading every candidate page in a full search
def countMatches(connection, phrase, filters, options):
    return sum(1 for match in iterMatches(connection, phrase, filters, options))

# finds the desired number of matches, and can start at a specific index
# TODO: Might want to print confidence of that specific page as a sanity point
# avoid counting in terminal prints due to line scroll limits
# since iterMatches returns a generator, it cannot be sliced to access specific indices, hence the use of enumerate
def getSentences(connection, phrase, filters, options, offset=0, limit=1): # require offset >= 0, limit >= 1
    phraseLen = len(phrase.surface)
    results = []
    cachedId, surfaceTokens = None, None # consecutive matches on same page reuse one read and one split
    for n, (pageId, i, date) in enumerate(iterMatches(connection, phrase, filters, options)):
        if n < offset: # skip until reach desired start index
            continue
        if pageId != cachedId: # the display text is only read for actually shown pages, and can re-use pages with multiple occurrences
            surfaceTokens = connection.execute("SELECT tokenizedText FROM pages WHERE id = ?", [pageId]).fetchone()[0].split()
            cachedId = pageId
        results.append({"matchedAs": ' '.join(surfaceTokens[i:i + phraseLen]),
                        "date": date,
                        "sentence": joinOCRChar(extractSentence(surfaceTokens, i, phraseLen))})
        if len(results) >= limit: # stop check after each append to avoid asking generator to check extra pages
            break # collected the desired number of results, return them
    return results

# match index is used for efficient scan analysis, remember where every match is so searching for a specific index uses a quick lookup rather than a full rescan
# Step 1: iterMatches matches everything; index thus agrees with it using the same SQL, same order, and same rules
# Step 2: Every match stores only page id and token position, 8 bytes total in the two arrays, never storing text
# Step 3: (if tallyWritten == True): count each written form to be shown by the showCounts table print
#         the page's display text will be needed to be read in the scan, but the one read is re-used if multiple matches on that page
#         tallyWritten is meant for the broad + case-insensitive scan that main() pre-empts the option input stage with
def buildMatchIndex(connection, phrase, filters, options, tallyWritten=False):
    index = MatchIndex(key=matchKey(phrase, filters, options), phraseLen=len(phrase.surface))
    cachedId, surfaceTokens = None, None # consecutive matches on same page reuse one read and one split
    for pageId, i, date in iterMatches(connection, phrase, filters, options):
        index.pageIds.append(pageId)
        index.tokenIdx.append(i)
        if tallyWritten:
            if pageId != cachedId:
                surfaceTokens = connection.execute("SELECT tokenizedText FROM pages WHERE id = ?", [pageId]).fetchone()[0].split()
                cachedId = pageId
            written = ' '.join(surfaceTokens[i:i + index.phraseLen])
            index.writtenCounts[written] = index.writtenCounts.get(written, 0) + 1
    return index

# follows similar structure as getSentences, which is persisted for testing
# reads from offset to offset + limit - 1 directly from the index
# no scanning, one read per distinct page for display; returns [] for any attempt to grab beyond last match
def getSentencesFromIndex(connection, index, offset=0, limit=1): # require offset >= 0, limit >= 1
    if offset < 0 or limit < 1: # sanity check inputs
        raise ValueError(f"offset must be >= 0 and limit >= 1; offset input was {offset}, limit input was {limit}")
    results = []
    cachedId, surfaceTokens, date = None, None, None # consecutive matches on same page reuse one read and one split
    for n in range(offset, min(offset + limit, len(index))): # cap range to either last match if less than the desired offset
        pageId, i = index.pageIds[n], index.tokenIdx[n]
        if pageId != cachedId:
            text, date = connection.execute("SELECT tokenizedText, date FROM pages WHERE id = ?", [pageId]).fetchone()
            surfaceTokens = text.split()
            cachedId = pageId
        results.append({"matchedAs": ' '.join(surfaceTokens[i:i + index.phraseLen]),
                        "date": date,
                        "sentence": joinOCRChar(extractSentence(surfaceTokens, i, index.phraseLen))})
    return results

def main(db = DB_PATH): 
    connection = sqlite3.connect(db)
    # tagger = fugashi.Tagger()
    # kks = pykakasi.kakasi()
    try:
        showOverview(getOverview(connection))
        while True:
            phrase = askPhrase()
            if phrase is None:
                continue
            showOldForms(connection, phrase)
            filters = askFilters()
            histogram = getYearHistogram(connection, phrase, filters)
            if not histogram:
                print("No results found for those filters")
                continue
            showHistogram(histogram)
            # guaranteed one full scan, data exploration of all candidate pages before selecting options
            # builds the broad + case-insensitive index for efficient lookup and written-form counts for display
            index = buildMatchIndex(connection, phrase, filters, SearchOptions(), tallyWritten=True) # Using default Search Options
            showCounts(index.writtenCounts, phrase)
            options = askOptions()
            if not index.isFor(phrase, filters, options): # Any case that isn't broad + case-insensitive needs a second full scan
                index = buildMatchIndex(connection, phrase, filters, options)
            total = len(index)
            if total == 0:
                print("No matches with those matching options")
                answer = askContinue() # zero-matches so disallow use of empty index
            else:
                while True: 
                    idx = askIndex(total) # enforces valid index choices
                    hits = getSentencesFromIndex(connection, index, offset=idx, limit=1) # still default display only one sentence for now
                    print(f"[matched as: {hits[0]['matchedAs']}] {hits[0]['date']}") # naively prints the only result we request
                    print(hits[0]["sentence"])
                    answer = askContinue(allowAnother=True)
                    if answer != "Another":
                        break
            if answer == "Exit":
                break
    except (KeyboardInterrupt, EOFError): # Ctrl-C or Ctrl-D exits cleanly
        print("User cancelled process")
    finally: # always runs at end
        connection.close()

if __name__ == "__main__":
    main()
