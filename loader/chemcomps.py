#!/usr/bin/env python3
#
# Chem comps come from the wwPDB chemical component dictionary (CCD), which
# job 001 of the reload DAG mirrors along with the rest of the PDB archive:
#  1. read the released components out of components.cif(.gz) into CSV files,
#     one per table,
#  2. load those CSVs into the chemcomps schema.
#
# The target tables are generated from the dictionary the same way entry tables
# are (see loader/starschema.py) -- but only the subset in TABLES below, and
# always typed.
#
# Until November 2026 the chem comps were copied from a separate database,
# ccdb, which was loaded from the CCD once, on 2020-07-10, and never updated.
# That load kept the CCD's Y and N in the yes_no flags of Chem_comp_atom and
# Chem_comp_bond, which then failed validation in every entry an annotator
# copied a chem comp into. The mapping here is the dictionary's
# (dict.nmrcifmatch), transform codes included, with the columns that load
# filled outside it (see CHEM_COMP); the entity saveframes are built the way
# that load built them. (The dictionary's mapping spells two of the CCD's items
# pdbx_*_coordinate_details, where the CCD has pdbx_*_coordinates_details.)
#

import argparse
import csv
import glob
import gzip
import os
import shutil
import sys
import tempfile
from configparser import ConfigParser

_UP = os.path.abspath(os.path.join(os.path.split(__file__)[0], ".."))
sys.path.append(_UP)
from loader import db, shadow, starschema

DB = "chemcomps"

TABLES = ("Atom_nomenclature",
          "Characteristic",
          "Chem_comp",
          "Chem_comp_SMILES",
          "Chem_comp_angle",
          "Chem_comp_atom",
          "Chem_comp_bio_function",
          "Chem_comp_bond",
          "Chem_comp_citation",
          "Chem_comp_common_name",
          "Chem_comp_db_link",
          "Chem_comp_descriptor",
          "Chem_comp_identifier",
          "Chem_comp_keyword",
          "Chem_comp_systematic_name",
          "Chem_comp_tor",
          "Chem_struct_descriptor",
          "Entity",
          "Entity_atom_list",
          "Entity_biological_function",
          "Entity_bond",
          "Entity_chem_comp_deleted_atom",
          "Entity_chimera_segment",
          "Entity_citation",
          "Entity_common_name",
          "Entity_comp_index",
          "Entity_comp_index_alt",
          "Entity_db_link",
          "Entity_keyword",
          "Entity_poly_seq",
          "Entity_systematic_name",
          "PDBX_chem_comp_feature",
          )

############################################################################################
# The CCD -> NMR-STAR mapping
#
# Each table is a list of (NMR-STAR column, source). A source is the name of an
# item in the component's mmCIF category (the value is copied, with '?' and
# '.' as null), flag(item) for transform code 10 (Y/N to yes/no), or a
# function of the component (see Component) for a value that isn't a straight
# copy.


class flag:
    """Transform code 10: the item is a boolean, written yes or no. pdbx2bmrb's
    reading of it (onedep2bmrb/pdbx2bmrb/convert.py); a null stays null."""

    def __init__(self, item):
        self.item = item

    def __call__(self, row):
        if row.get(self.item) is None:
            return None
        return "yes" if row[self.item].strip().lower() in ("y", "yes", "t", "true", "1") else "no"


CHEM_COMP = [
    ("Sf_category", lambda c: "chem_comp"),
    ("Sf_framecode", lambda c: c.chem_comp_label),
    ("Entry_ID", lambda c: c.id),
    ("Sf_ID", lambda c: c.chem_comp_sf_id),
    ("ID", "id"),
    ("Provenance", lambda c: "PDB"),
    ("Name", "name"),
    # the dictionary's enumeration is in capitals, as the CCD was until it
    # started writing new and remediated components' types in lower case
    ("Type", lambda c: (c.chem_comp.get("type") or "").upper() or None),
    ("BMRB_code", "id"),
    ("PDB_code", "id"),
    ("Ambiguous_flag", flag("pdbx_ambiguous_flag")),
    ("Initial_date", "pdbx_initial_date"),
    ("Modified_date", "pdbx_modified_date"),
    ("Release_status", "pdbx_release_status"),
    ("Replaced_by", "pdbx_replaced_by"),
    ("Replaces", "pdbx_replaces"),
    ("One_letter_code", "one_letter_code"),
    ("Three_letter_code", "three_letter_code"),
    # the CCD no longer has these, so they are counted (deuterium counts as
    # heavy, as it did in ccdb)
    ("Number_atoms_all", lambda c: str(c.atoms_all)),
    ("Number_atoms_nh", lambda c: str(c.atoms_nh)),
    ("Subcomponent_list", "pdbx_subcomponent_list"),
    ("InChI_code", lambda c: c.inchi),
    # not in the CCD any more, so null (ccdb had no for all of them, even ALA)
    ("Mon_nstd_flag", flag("mon_nstd_flag")),
    ("Mon_nstd_class", "mon_nstd_class"),
    ("Mon_nstd_details", "mon_nstd_details"),
    ("Mon_nstd_parent", "mon_nstd_parent"),
    ("Mon_nstd_parent_comp_ID", "mon_nstd_parent_comp_id"),
    ("Synonyms", lambda c: c.synonyms),
    ("Formal_charge", "pdbx_formal_charge"),
    ("Aromatic", lambda c: c.aromatic),
    ("Formula", "formula"),
    ("Formula_weight", "formula_weight"),
    ("Model_details", "model_details"),
    ("Model_erf", "model_erf"),
    ("Model_source", "model_source"),
    ("Model_coordinates_details", "pdbx_model_coordinates_details"),
    ("Model_coordinates_missing_flag", flag("pdbx_model_coordinates_missing_flag")),
    ("Ideal_coordinates_details", "pdbx_ideal_coordinates_details"),
    ("Ideal_coordinates_missing_flag", flag("pdbx_ideal_coordinates_missing_flag")),
    ("Model_coordinates_db_code", "pdbx_model_coordinates_db_code"),
    ("Processing_site", "pdbx_processing_site"),
]

CHEM_COMP_ATOM = [
    ("Atom_ID", "atom_id"),
    ("BMRB_code", "atom_id"),
    ("PDB_atom_ID", "atom_id"),
    ("Alt_atom_ID", "alt_atom_id"),
    ("Type_symbol", "type_symbol"),
    ("Stereo_config", "pdbx_stereo_config"),
    ("Charge", "charge"),
    ("Align", "pdbx_align"),
    ("Aromatic_flag", flag("pdbx_aromatic_flag")),
    ("Leaving_atom_flag", flag("pdbx_leaving_atom_flag")),
    ("Model_Cartn_x", "model_Cartn_x"),
    ("Model_Cartn_y", "model_Cartn_y"),
    ("Model_Cartn_z", "model_Cartn_z"),
    ("Model_Cartn_x_ideal", "pdbx_model_Cartn_x_ideal"),
    ("Model_Cartn_y_ideal", "pdbx_model_Cartn_y_ideal"),
    ("Model_Cartn_z_ideal", "pdbx_model_Cartn_z_ideal"),
    ("PDBX_ordinal", "pdbx_ordinal"),
]

CHEM_COMP_BOND = [
    ("ID", "pdbx_ordinal"),
    ("Value_order", "value_order"),
    ("Atom_ID_1", "atom_id_1"),
    ("Atom_ID_2", "atom_id_2"),
    ("Aromatic_flag", flag("pdbx_aromatic_flag")),
    ("Stereo_config", "pdbx_stereo_config"),
    ("Ordinal", "pdbx_ordinal"),
]

CHEM_COMP_DESCRIPTOR = [
    ("Descriptor", "descriptor"),
    ("Type", "type"),
    ("Program", "program"),
    ("Program_version", "program_version"),
]

CHEM_COMP_IDENTIFIER = [
    ("Identifier", "identifier"),
    ("Type", "type"),
    ("Program", "program"),
    ("Program_version", "program_version"),
]

PDBX_CHEM_COMP_FEATURE = [
    ("Type", "type"),
    ("Value", "value"),
    ("Source", "source"),
    ("Support", "support"),
]

# The loop tables: the CCD category each row comes from, and its columns. Every
# row also gets the chem comp's Sf_ID, Entry_ID and Comp_ID.
CHEM_COMP_LOOPS = {
    "Chem_comp_atom": ("chem_comp_atom", CHEM_COMP_ATOM),
    "Chem_comp_bond": ("chem_comp_bond", CHEM_COMP_BOND),
    "Chem_comp_descriptor": ("pdbx_chem_comp_descriptor", CHEM_COMP_DESCRIPTOR),
    "Chem_comp_identifier": ("pdbx_chem_comp_identifier", CHEM_COMP_IDENTIFIER),
    "PDBX_chem_comp_feature": ("pdbx_chem_comp_feature", PDBX_CHEM_COMP_FEATURE),
}

# A saveframe of its own for each chem comp, holding it as a one-component
# non-polymer entity, as the ccdb load made them
ENTITY = [
    ("Sf_category", lambda c: "entity"),
    ("Sf_framecode", lambda c: "entity_%s" % (c.id,)),
    ("Entry_ID", lambda c: c.id),
    ("Sf_ID", lambda c: c.entity_sf_id),
    ("ID", lambda c: "1"),
    ("BMRB_code", lambda c: c.id),
    ("Name", lambda c: c.chem_comp.get("name")),
    ("Type", lambda c: "water" if c.id == "HOH" else "non-polymer"),
    ("Nonpolymer_comp_ID", lambda c: c.id),
    ("Nonpolymer_comp_label", lambda c: c.chem_comp_label),
    ("Number_of_nonpolymer_components", lambda c: "1"),
    ("Formula_weight", lambda c: c.chem_comp.get("formula_weight")),
]

ENTITY_COMP_INDEX = [
    ("ID", lambda c: "1"),
    ("Auth_seq_ID", lambda c: "1"),
    ("Comp_ID", lambda c: c.id),
    ("Comp_label", lambda c: c.chem_comp_label),
    ("Sf_ID", lambda c: c.entity_sf_id),
    ("Entry_ID", lambda c: c.id),
    ("Entity_ID", lambda c: "1"),
]

# The ccdb load wrote each of these rows twice, and left rows behind for
# entities it didn't release; that isn't repeated
ENTITY_NAMES = {
    "Entity_common_name": (["Name", "Type", "Sf_ID", "Entry_ID", "Entity_ID"],
                           lambda c: [(c.chem_comp.get("name"), "BMRB")]),
    "Entity_systematic_name": (["Name", "Naming_system", "Sf_ID", "Entry_ID", "Entity_ID"],
                               lambda c: [(c.chem_comp.get("name"), "BMRB"),
                                          (c.chem_comp.get("three_letter_code") or c.id, "Three letter code")]),
}


############################################################################################
# Reading the CCD


def _blocks(path):
    """The data blocks of the CIF file at path (which may be gzipped), one at a
    time. Reading all of components.cif at once takes over 3 GB, so each
    block is parsed on its own. A block starts at a line beginning with data_,
    except inside a text field (the lines between two that begin with ;)."""

    import gemmi

    opener = gzip.open if path.endswith(".gz") else open
    lines = []
    in_text = False
    with opener(path, "rt", encoding="utf-8") as source:
        for line in source:
            if line.startswith(";"):
                in_text = not in_text
            elif not in_text and line.startswith("data_") and lines:
                yield gemmi.cif.read_string("".join(lines)).sole_block()
                lines = []
            lines.append(line)
    if in_text:
        raise Exception("%s ends inside a text field" % (path,))
    if lines:
        yield gemmi.cif.read_string("".join(lines)).sole_block()


def _category(block, name):
    """The rows of a category, as dicts of item name -> value, with nulls ('?'
    and '.') as None."""

    import gemmi

    table = block.find_mmcif_category("_%s." % (name,))
    if not table:
        return []
    items = [tag[len(name) + 2:] for tag in table.tags]
    return [{item: None if gemmi.cif.is_null(row[i]) else row.str(i) for i, item in enumerate(items)}
            for row in table]


class Component:
    """One chem comp of the CCD."""

    def __init__(self, block, chem_comp_sf_id):
        chem_comp = _category(block, "chem_comp")
        if len(chem_comp) != 1:
            raise Exception("data_%s has %d _chem_comp rows" % (block.name, len(chem_comp),))
        self.chem_comp = chem_comp[0]
        self.id = self.chem_comp.get("id")
        if not self.id:
            raise Exception("data_%s has no _chem_comp.id" % (block.name,))
        self.block = block
        self.chem_comp_sf_id = chem_comp_sf_id
        self.entity_sf_id = None
        self.chem_comp_label = "chem_comp_%s" % (self.id,)
        self.loops = {table: _category(block, category) for table, (category, _) in CHEM_COMP_LOOPS.items()}

    @property
    def released(self):
        return self.chem_comp.get("pdbx_release_status") == "REL"

    @property
    def inchi(self):
        for row in self.loops["Chem_comp_descriptor"]:
            if row.get("type") == "InChI":
                return row.get("descriptor")
        return None

    @property
    def atoms_all(self):
        return len(self.loops["Chem_comp_atom"])

    @property
    def atoms_nh(self):
        return sum(1 for row in self.loops["Chem_comp_atom"] if row.get("type_symbol") != "H")

    @property
    def aromatic(self):
        """Whether any of its atoms is aromatic."""
        flags = [flag("pdbx_aromatic_flag")(row) for row in self.loops["Chem_comp_atom"]]
        return "yes" if "yes" in flags else "no"

    @property
    def synonyms(self):
        """Its synonyms, which the CCD has moved from _chem_comp.pdbx_synonyms
        to the _pdbx_chem_comp_synonyms loop."""
        if self.chem_comp.get("pdbx_synonyms"):
            return self.chem_comp["pdbx_synonyms"]
        names = [row["name"] for row in _category(self.block, "pdbx_chem_comp_synonyms") if row.get("name")]
        return "; ".join(dict.fromkeys(names)) or None


def _value(source, row, component):
    """A column's value: source is an item of row, a flag of one, or a
    function of the component."""
    if isinstance(source, flag):
        return source(row)
    if callable(source):
        return source(component)
    return row.get(source)


class _Tables:
    """A CSV file for each table, with its columns as the header."""

    def __init__(self, where):
        self.where = where
        self.files = {}
        self.writers = {}
        self.counts = {}

    def write(self, table, columns, row):
        if table not in self.writers:
            f = open(os.path.join(self.where, table + ".csv"), "w", encoding="utf-8", newline="")
            self.files[table] = f
            self.writers[table] = csv.writer(f, lineterminator="\n")
            self.writers[table].writerow(columns)
            self.counts[table] = 0
        # an empty value is written unquoted, which \copy reads as null
        self.writers[table].writerow(["" if _ is None else _ for _ in row])
        self.counts[table] += 1

    def close(self):
        for f in self.files.values():
            f.close()


def components_file(config):
    """The CCD file named by the components option of the [chemcomps] section."""

    if not config.has_option(DB, "components"):
        raise Exception("No components in [%s] section in config file" % (DB,))
    path = config.get(DB, "components")
    if not os.path.isfile(path):
        raise Exception("CCD file %s not found" % (path,))
    return path


def build(path, where, verbose=False):
    """Writes a CSV file per table to where, from the released components of
    the CCD file at path. Returns the number of rows written to each."""

    if verbose:
        sys.stdout.write("build(%s)\n" % (path,))
    assert os.path.isdir(where)
    for f in glob.glob(os.path.join(where, "*.csv")):
        os.unlink(f)

    tables = _Tables(where)
    entities = []
    seen = set()
    skipped = 0
    try:
        for block in _blocks(path):
            component = Component(block, len(entities) + 1)
            if not component.released:
                skipped += 1
                continue
            if component.id in seen:
                raise Exception("%s is in %s twice" % (component.id, path,))
            seen.add(component.id)

            tables.write("Chem_comp", [column for column, _ in CHEM_COMP],
                         [_value(source, component.chem_comp, component) for _, source in CHEM_COMP])
            for table, (_, columns) in CHEM_COMP_LOOPS.items():
                for row in component.loops[table]:
                    tables.write(table, [column for column, _ in columns] + ["Sf_ID", "Entry_ID", "Comp_ID"],
                                 [_value(source, row, component) for _, source in columns]
                                 + [component.chem_comp_sf_id, component.id, component.id])
            # only what the entities need, rather than the whole block
            component.block = component.loops = None
            entities.append(component)

        # The entities' Sf_IDs follow the chem comps'
        for component in entities:
            component.entity_sf_id = component.chem_comp_sf_id + len(entities)
            tables.write("Entity", [column for column, _ in ENTITY], [source(component) for _, source in ENTITY])
            tables.write("Entity_comp_index", [column for column, _ in ENTITY_COMP_INDEX],
                         [source(component) for _, source in ENTITY_COMP_INDEX])
            for table, (columns, names) in ENTITY_NAMES.items():
                for name, kind in names(component):
                    tables.write(table, columns, [name, kind, component.entity_sf_id, component.id, "1"])
    finally:
        tables.close()

    if not entities:
        raise Exception("no released chem comps in %s" % (path,))
    if verbose:
        sys.stdout.write("%d released chem comps, %d not released\n" % (len(entities), skipped,))
        for table, count in sorted(tables.counts.items()):
            sys.stdout.write("  %s: %d rows\n" % (table, count,))
    return tables.counts


# main
#
def dump_and_load(config, verbose=False):
    """Loads the chem comps of the CCD into the chemcomps shadow schema. (The
    name is from when they were dumped from ccdb.)"""

    path = components_file(config)
    wd = tempfile.mkdtemp()
    try:
        build(path, where=wd, verbose=verbose)
        load(config, where=wd, verbose=verbose)
        if config.has_option(DB, "rouser"):
            if not db.add_ro_grants(db.dsn(config, DB), schema=shadow.target(config, DB),
                                    user=config.get(DB, "rouser"), config=config,
                                    verbose=verbose):
                raise Exception("failed to grant %s read access to %s"
                                % (config.get(DB, "rouser"), shadow.target(config, DB),))
    finally:
        shutil.rmtree(wd)


def _target(config):
    """Connection parameters for the database being loaded into."""

    if not config.has_section("dictionary"):
        raise Exception("No [dictionary] section in config file")
    if not config.has_option("dictionary", "database"):
        raise Exception("No database in [dictionary] section in config file")

    dsn = db.dsn(config, DB)
    if "host" not in dsn:
        raise Exception("No host in DSN")
    return dsn


# load the chem comps from the CSV files build() wrote
#
def load(config, where, verbose=False):

    if verbose:
        sys.stdout.write("load(%s)\n" % (where,))
    indir = os.path.realpath(where)
    assert os.path.isdir(indir)

    dsn = _target(config)

    # The whole schema is rebuilt from scratch every time -- the table set
    # comes from the dictionary, so only a re-create picks up a dictionary
    # change -- but it is the *shadow* that gets dropped and rebuilt, never the
    # live one.  Dropping the live `chemcomps` is fine on a build database
    # nobody reads and is an outage on the database being served.
    schema = shadow.target(config, DB)

    with db.connection(dsn, autocommit=True) as conn:
        with conn.cursor() as curs:
            curs.execute("set client_min_messages=WARNING")
            curs.execute("drop schema if exists %s cascade" % (schema,))
            curs.execute("create schema %s" % (schema,))
        # only the chem-comp subset of the dictionary, and always typed
        starschema.create_tables(conn, schema, shadow.dict_schema(conn, config),
                                 use_types=True, only=TABLES, verbose=verbose)

    loaded = []
    for f in sorted(glob.glob(os.path.join(indir, "*.csv"))):
        table = os.path.splitext(os.path.split(f)[1])[0]
        # no table was created for these, so loading one would just fail
        if table not in TABLES:
            raise Exception("%s.csv is not one of the chem comp tables" % (table,))
        # `schema`, not DB: the section is named for the schema it loads, so
        # passing the section name worked right up until the two differed --
        # which is exactly what the shadow suffix does.
        if not db.copy_from_csv(dsn, filename=f, schema=schema, table=table,
                                config=config, verbose=verbose):
            raise Exception("failed to load %s into %s" % (f, schema,))
        loaded.append(table)

    add_indexes(dsn, schema, loaded, verbose=verbose)


# The column each saveframe table is looked up by. Every other table is looked
# up by Sf_ID.
FRAME_KEYS = {"Chem_comp": "ID", "Entity": "Nonpolymer_comp_ID"}


def add_indexes(dsn, schema, tables, verbose=False):
    """Indexes the columns the API looks chem comps up by
    (bmrbapi/utils/querymod.py, create_chemcomp_from_db): each saveframe by
    its chem comp's ID, and each loop's rows by Sf_ID. Without them every
    lookup is a full scan of the table -- a third of a second for each chem
    comp in Chem_comp_atom and Chem_comp_bond alone -- and the API's reload
    (job 401), which looks up every chem comp, takes hours. Only the tables
    with rows (tables) are indexed; the empty ones are scanned in no time."""

    with db.connection(dsn, autocommit=True) as conn:
        with conn.cursor() as curs:
            for table in tables:
                sql = "create index on %s (%s)" % (db.qualified(schema, table),
                                                   db.quote(FRAME_KEYS.get(table, "Sf_ID")),)
                if verbose:
                    sys.stdout.write(sql + "\n")
                curs.execute(sql)
                # so the planner uses them straight away, rather than once
                # autovacuum gets round to the new tables
                curs.execute("analyze %s" % (db.qualified(schema, table),))


####################################################################################################
#
#
if __name__ == "__main__":

    ap = argparse.ArgumentParser(description="Load the released chem comps of the wwPDB CCD")
    ap.add_argument("-v", "--verbose", default=False, action="store_true",
                    help="print lots of messages to stdout", dest="verbose")
    ap.add_argument("-t", "--time", help="time the operatons", dest="time",
                    action="store_true", default=False)
    ap.add_argument("-c", "--config", help="config file", dest="conffile", required=True)
    ap.add_argument("-d", "--outdir", help="directory for the CSV files", dest="outdir", required=True)
    ap.add_argument("--load-only", help="load the CSV files already in outdir", dest="build",
                    action="store_false", default=True)
    ap.add_argument("--build-only", help="only write the CSV files", dest="load",
                    action="store_false", default=True)
    args = ap.parse_args()

    cp = ConfigParser()
    cp.read(os.path.realpath(args.conffile))

    import loader
    if args.build:
        with loader.timer(label="build chemcomps", silent=not args.time):
            build(components_file(cp), where=args.outdir, verbose=args.verbose)

    if args.load:
        with loader.timer(label="load chemcomps", silent=not args.time):
            load(config=cp, where=args.outdir, verbose=args.verbose)

#
# eof
