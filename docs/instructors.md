# Instructor import

Step one adds instructor extraction, a searchable directory at `/instructors`,
instructor profiles with events taught, and instructor rosters on event pages.
Evaluations and instructor statistics are outside this change.

Upload a Master Tracer workbook through Import. The existing `tableInst` table
uses the same `Name and Last Name` header as country tables. Empty and TOTAL rows
are ignored. Names are enriched from `ParticipantsLista` and `ParticipantsList`
using the existing participant name matching. Position, organization, email,
phone and country can also come directly from columns in `tableInst`.
The registration import also retains gender, date/place/country of birth,
citizenships, diet, unit, rank, international authority and biography in the
instructor profile. Supplied values use the same date, email, phone and gender
conventions as participants; legacy profiles can omit those fields.
Instructor biographies are translated to English during Master Tracker import
using the existing Google Translate helper (`utils/translation.py`), with
automatic source-language detection. Empty bios are skipped, duplicate bios
are translated once per import, and the complete translated text is shown in
the editable preview and saved as `instructors.bio_short`. English text stays
in English. If the service is unavailable, the original text is retained so
the import can continue; it can be reviewed or translated on a later import.
Instructor representing country, birth country and citizenships use the display
labels from `countries`, including the region. Instructor-only aliases such as
REPUBLIKA HRVATSKA and REPUBLIC OF CROATIA resolve to the Croatia record.
Instructor country answers containing `HRV` or `CRO` (case-insensitive) also
resolve to Croatia, covering typos such as `REPOBLIC OF CROATIA` and extra text
such as `Country: HRV`. Exact reference-country matches take priority.
The same normalization covers the United States, Montenegro, Bosnia and
Herzegovina, Serbia, Albania, Kosovo and North Macedonia, including common
English names, Latin-script local names and two/three-letter abbreviations
(for example US/USA, Crna Gora/MNE, BiH, Srbija/SRB, Shqipëria/ALB,
Republika e Kosovës/XK and Severna Makedonija/MKD).
Country-only document issuers are normalized too; issuing agencies and cities
remain free text. This does not change participant country processing.
Instructors are kept separate from participants, facilitators and technicians.
An instructor can still be a participant when also listed in a country table.

Review and edit instructors in the import preview before uploading. Only names
are mandatory. Workbooks without `tableInst` continue to import normally.
When representing country is missing, a single recorded citizenship supplies a
suggestion. The country field is red and labeled for review. Check **Country
reviewed** after confirming or correcting it. Until then, the country remains
red in the instructor directory, profile and event roster, including after
import. Saving a preview keeps this review flag. Multiple distinct citizenships
are left blank for manual selection, and explicit country values take priority.
For an event that already exists, choose **Import instructors only** in the
preview. This adds to the instructor roster, preserving event details and
participant attendance. Repeating that action does not duplicate the links.
For an event that already exists, the preview explicitly shows that status and
checks each file participant against stored profiles and event attendance.
Matched attendees are labeled **Already loaded**, with their PIDs. Existing
profiles absent from this event are distinguished from unmatched records.
These participants are read-only: profile/travel validation for a new import
does not run, and saving or importing instructors preserves the original event,
participant PIDs, profiles and participant-event snapshots.

Profiles live in `instructors`; events store their IDs in `instructors`.
Per-event registration details live in `instructor_events`, linked by
`instructor_id` and `event_id`. These contain transportation, other transport
details, traveling from, returning to, visa requirement, the document used
(type, number, issue/expiry dates and issuer), and bank name, IBAN/type and SWIFT.
Each instructor/event pair has one record. New fields update only that event;
blank or omitted fields keep previously saved details. No placeholder travel
values are invented. Instructor and participant snapshots share field types
and validation rules. Profiles, snapshots and event rosters save in the same
MongoDB transaction, after validating every instructor before any write.

Review these fields in the import preview. **Event details** on a roster or
instructor's event history opens the saved registration snapshot. Event views
and teaching history also use `instructor_events`, with the existing event ID
array retained for backward compatibility.

IDs are deterministic UUIDs from the case/whitespace normalized name and country.
Accents remain significant. Matching name and country reuse a profile across
events. Blank fields do not erase previously stored contact information.
Adding a country to a previously blank profile retains its ID and event links.
Subsequent imports preserve a country already reviewed. Different known
countries produce separate profiles; review the country consistently when
reimporting. Same-name instructors from the same
country currently share a profile. A future identity review workflow may be
needed if such a collision occurs.

MongoDB's built-in `_id` index enforces instructor uniqueness. Imports use the
existing transaction for instructor profiles, participant records and events.
Legacy events default to an empty instructor roster; existing attendance is
not automatically classified as instructors.

## Reference layouts

PFE26M5 is the reference format for future workbooks. Its instructor roster is
`Participants!tableInst` (`A46:K49`, two populated names). Instructor profiles
are enriched from `MAIN ONLINE!ParticipantsList` (`B2:AG32`). This format has
separate `Unit` and `Position` columns. Its `ParticipantsLista` table is on the
sheet named `ParticpantsList` (`B2:H23`). Tables are found by their names, so
sheet spelling, capitalization and row offsets do not need to be fixed.

PFE25M1 remains supported: `tableInst` contains six instructor names, with the
lookup tables on `Main Online` and `Participants List`.

Both supplied samples passed structure validation and read-only parsing.
PFE26M5 leaves the instructors' Country cells blank; both receive United States
from their recorded citizenship, marked red for review. Positions,
organizations and contact details also come from MAIN ONLINE. Missing cells
never become the text `None` or `nan` in instructor
profiles. A country in ParticipantsLista is also used when MAIN ONLINE has no
country for the instructor.

Original sample workbooks are retained locally as ignored attachments, without
being committed. Regression tests reproduce their relevant layouts using
fictional data, including the suffix in an instructor surname, blank rows and
separate facilitator and technician tables. Real-file verification disables
database writes and external translation.

## Existing records

Re-upload the original Master Tracker and choose **Import instructors only** to
populate registration snapshots for existing instructor/event links. Existing
instructor IDs, participant attendance and other events' snapshots are retained.

For attendance links without the original workbook, an optional migration has
a dry run by default:

```sh
PYTHONPATH=. python migrations/003_instructor_event_links.py
PYTHONPATH=. python migrations/003_instructor_event_links.py --apply
```

It creates only missing links from existing event rosters and sets the unique
instructor/event index. It does not manufacture historical travel/banking
details, overwrite existing snapshots, or delete data. Registration details
still require reimporting a source workbook. Normal imports use a deterministic
snapshot `_id` to enforce pair uniqueness even before optional index setup.

Existing instructor documents display canonical labels immediately after
deployment. Reimporting matches country aliases to the existing instructor ID,
retaining event and snapshot links; ambiguous matches require review. Country
search also recognizes aliases still stored in legacy documents.
To normalize the stored labels in place, an optional migration is available:

```sh
PYTHONPATH=. python migrations/004_normalize_instructor_countries.py
PYTHONPATH=. python migrations/004_normalize_instructor_countries.py --apply
```

It touches only country fields in `instructors` and country-only document issuers
in `instructor_events`. It retains IDs, links and review flags and leaves all
participant collections untouched.
