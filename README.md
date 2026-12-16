# japanese-american-XML-database
plan: convert XML files from Japanese American newspapers up to 1942 into an indexed database, readily available for linguistic analysis.

## Usage (Command Line Interface)
this method uses the older terminal interface, with globally installed libraries.

requires:
* Python >= 3.9 for [fugashi](https://pypi.org/project/fugashi/)
* Python >= 3.8 for [pykakasi](https://pypi.org/project/pykakasi/)

install, find, and uninstalling fugashi package for tokenization by running this in your terminal:

```bash
pip install fugashi unidic-lite
pip show fugashi
pip uninstall fugashi unidic-lite
```

install pykakasi for hiragana, katakana, kanji, and rōmaji (Hepburn) auto-transliteration:

```bash
pip install pykakasi
```

run xml-extraction-unicode.py in order to first generate a reusable indexed database file.

if database creation fails or crashes at any point, feel free to re-run the extraction python file. It will continue where it left off.

if any files are to be added, deleted, or updated, it's advisable to create a new database file from scratch via the extractor.

you likely will need to edit the database extraction file to define your rootLocation variable, which should contain the ALTO-XML newspaper archives to be processed.

## Usage (Web App)
this method uses the new website interface, with isolated environment variables.

requires:
* Python >= 3.11 for [FastAPI](https://pypi.org/project/fastapi/)
* Python >= 3.9 for [fugashi](https://pypi.org/project/fugashi/)
* Python >= 3.8 for [pykakasi](https://pypi.org/project/pykakasi/)

activating the virtual environment (venv) will handle installation of all necessary libraries.
procedure to set up venv:
* install Python 3.12 from the Microsoft Store
* from a terminal, run these commands:

```bash
git clone <the-repo-url>
cd japanese-american-XML-database
```
* this copies the project files (excluding the database) onto your local machine
* Changing Directory prepares us to set up the venv in the right place

```bash
python3.12 -m venv .venv
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```
* these commands install the venv libraries as suggested by the requirements.txt file
* in every new terminal, you'll re-run the ".\.venv\Scripts\Activate.ps1" command

```bash
fastapi dev api.py
```
* this launches the web app on your machine! Don't forget to check you've downloaded the database
* the database is excluded from the github repo for rights and privacy concerns

```bash
$env:NEWSPAPER_DB = "D:\data\test_newspaper_vers1.db"
```
* optionally: if you have a different DB file you'd like to use, you can run this command with
* replace "test_newspaper_vers1.db" with the file's name (must be built with the same venv version)

## Notes

unidic-lite still in use, but full unidic should be used for "production" ready release.

FTS queries are case-insensitive and are currently page counted
user-prompt queries are case-sensitivity optional and are true occurrence counted

XML files are organized by the ALTO-XML schema:
https://en.wikipedia.org/wiki/Analyzed_Layout_and_Text_Object

gitignore -> prevents specified files from being tracked

