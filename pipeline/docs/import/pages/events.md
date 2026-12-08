> Source document for a Genie Code bulk import into the domain "Events and Venues". 3 terms. Generated from catalog/pages by tools/catalog_tool.py; edit the YAML, not this file.


# Event

Synonyms: none
Description: A single ticketed occasion: a game or a concert.
Owner: event_programming
Related assets: table `pipeline_mlb_dev.silver.tix_event`

## Definition
An event has one start time, one venue and a category. Sports and special events share one table; a sport is filled in only for sports, and the people or teams taking part live in a separate participant link.

## Why one table
A concert needs no home team, and a new sport needs no new column.

# Event category

Synonyms: none
Description: Whether an event is a sport or a special event such as a concert.
Owner: event_programming
Related assets: table `pipeline_mlb_dev.silver.tix_event`

## Values
- sport: baseball, football or basketball (the sport column says which)
- concert: a performer, no sport

Fees and pricing differ by category, which is why it is stored on the event.

# Event tag

Synonyms: none
Description: A label describing an event, such as rivalry or family friendly, used to understand customer preferences.
Owner: event_programming
Related assets: table `pipeline_mlb_dev.silver.tix_event_tag`

## Definition
Tags are many-to-many: an event has several tags and a tag applies to many events. They are the bridge between what a visitor looked at and what they prefer.
