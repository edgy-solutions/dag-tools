-- Invented names. "DockShifts" is a quoted mixed-case identifier on purpose:
-- without one, a case difference between publishers could not show up.
create schema harbor;

create table harbor.crates (
    crate_id integer primary key,
    berth text not null,
    weight_kg numeric(10, 2)
);
insert into harbor.crates values (1, 'north', 120.50), (2, 'south', 80.00), (3, 'north', 45.25);

create table harbor."DockShifts" (
    shift_id integer primary key,
    crew text not null,
    berth text not null
);
insert into harbor."DockShifts" values (1, 'alpha', 'north'), (2, 'bravo', 'south');
