# test_consistency.py -- run with:  python test_consistency.py     (or:  pytest test_consistency.py)
# Placed next to query.py. Run it after changing getOccurrenceCounts(), iterMatches(), buildMatchIndex() or getSentencesFromIndex(),
# on your REAL database (test_index.py is the companion that needs no database).
# Check 1 (check): the counts block and the sentence search still agree. main() no longer reuses sum(counts.values()) as its total
#   (it uses len(index)), but getOccurrenceCounts is a separate implementation, so this agreement is an independent cross-check.
# Check 2 (checkIndex): for all four option modes, the match index has the same total, the same written-form counts (default mode)
#   and the same sentences at the first / middle / last offset as the older scanning functions.
import sqlite3
import query

# (typed phrase, start year, end year, newspaper codes). Edit these to phrases that exist in your DB.
# Keep them reasonably narrow: the test does full scans, so nws + one year is fast and a whole decade of every paper is not.
CASES = [("二世", 1940, 1940, ["nws"]),
         ("二世", 1935, 1935, ["tnj"]),
         ("二世", 1930, 1940, ["nws", "tnj"])]

# Narrower than CASES: checkIndex builds an index, counts, and runs several full scans for EACH of the 4 modes (a few minutes in total)
INDEX_CASES = [("二世", 1940, 1940, ["nws"]),
               ("二世", 1935, 1935, ["tnj"])]

def check(text, startYear, endYear, papers):
    connection = sqlite3.connect(query.DB_PATH)
    phrase = query.parsePhrase(text)
    filters = query.SearchFilters(startYear, endYear, [query.newspapers[p] for p in papers])
    options = query.SearchOptions()  # broad + case-insensitive: the one mode where main() takes its total from the counts block

    counts = query.getOccurrenceCounts(connection, phrase, filters)
    counted = sum(counts.values())
    scanned = query.countMatches(connection, phrase, filters, options)
    assert counted == scanned, f"{text!r}: the counts block says {counted} but iterMatches finds {scanned}" # displays repr of text, aka '二世' rather than 二世

    if scanned:  # every index the user is allowed to type must exist, and none beyond it
        assert query.getSentences(connection, phrase, filters, options, offset=scanned - 1), f"{text!r}: the last index ({scanned - 1}) has no sentence"
        assert not query.getSentences(connection, phrase, filters, options, offset=scanned), f"{text!r}: there are more matches than the total {scanned}"
    connection.close()
    return counts

def checkIndex(text, startYear, endYear, papers):
    connection = sqlite3.connect(query.DB_PATH)
    phrase = query.parsePhrase(text)
    filters = query.SearchFilters(startYear, endYear, [query.newspapers[p] for p in papers])
    for exact, sensitive in ((False, False), (False, True), (True, False), (True, True)):
        options = query.SearchOptions(exact, sensitive)
        isDefault = not exact and not sensitive # main() builds the written-form tally only for broad + case-insensitive
        label = f"{text!r} exact={exact} sensitive={sensitive}"
        index = query.buildMatchIndex(connection, phrase, filters, options, tallyWritten=isDefault)
        total = query.countMatches(connection, phrase, filters, options)
        assert len(index) == total, f"{label}: the index holds {len(index)} matches but countMatches finds {total}"
        assert index.isFor(phrase, filters, options), f"{label}: the index does not recognise its own search"
        if isDefault: # getOccurrenceCounts shares no code with iterMatches, so this is an independent check of the tally
            assert index.writtenCounts == query.getOccurrenceCounts(connection, phrase, filters), f"{label}: written-form counts differ"
        if total:
            for offset in sorted({0, total // 2, total - 1}): # first, middle and last match number
                fromIndex = query.getSentencesFromIndex(connection, index, offset)
                assert fromIndex == query.getSentences(connection, phrase, filters, options, offset), f"{label}: sentence differs at offset {offset}"
        assert query.getSentencesFromIndex(connection, index, total) == [], f"{label}: an offset past the last match must return nothing"
    connection.close()

def test_index_matches_the_scanning_functions():
    for case in INDEX_CASES:
        checkIndex(*case)

def test_counts_block_matches_sentence_search():
    for n, case in enumerate(CASES):
        counts = check(*case)
        # print(f"\nPassed case #{n}: {case} with counted == scanned of {sum(counts.values())}") # for full written form : count breakdown
        query.showCounts(counts, query.parsePhrase(case[0]))

if __name__ == "__main__":
    test_counts_block_matches_sentence_search()
    print("OK: the counts block and the sentence search agree")
    test_index_matches_the_scanning_functions()
    print("OK: the match index agrees with the scanning functions in all four modes")
