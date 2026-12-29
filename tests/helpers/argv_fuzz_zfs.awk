# Shared model helpers and the hot fake-zfs role for the seeded argv-boundary
# fuzz (tests/run_argv_fuzz.sh). tests/helpers/argv_fuzz.sh runs this file
# alone for every fake zfs call:
#   LC_ALL=C awk -f tests/helpers/argv_fuzz_zfs.awk -- [ARG...]
# and prepends it before tests/helpers/argv_fuzz.awk for the cold gen and check
# roles:
#   LC_ALL=C awk -v role=ROLE -f tests/helpers/argv_fuzz_zfs.awk \
#       -f tests/helpers/argv_fuzz.awk
# Keeping the zfs role in its own file avoids reparsing the generator and
# checker on every fake zfs invocation while keeping one copy of the model
# helpers. Everything runs in BEGIN, and LC_ALL=C keeps every string a byte
# string.
#
# Escaped text: printable ASCII stays as it is, a backslash becomes "\\" and
# any other byte "\ooo". The encoding is one-to-one and holds no tab or
# newline, so escaped fields are TAB-separated with one record per line.
#
# Model file ("model"; names and values escaped, TAB-separated). The fake zfs
# appends one record per mutation, and a later record wins:
#   D name guid                     a dataset exists
#   V name volsize                  that dataset is a volume (zvol)
#   M name                          a destination dataset zxfer may create
#   S dataset snap guid time        a snapshot exists
#   P dataset property value source a property row (source "local" or "-")
#   X dataset property              zfs inherit dropped a local row
# Awk compares strings that look numeric as numbers, so names, values and
# guids are compared with same(), which forces a string comparison.

BEGIN {
	for (code = 1; code < 256; code++) {
		byte = sprintf("%c", code)
		byte_code[byte] = code
		octal_byte[sprintf("%03o", code)] = byte
	}
	if (role == "" || role == "zfs")
		exit zfs_main()
}

################################################################################
# Shared: escaping, the model, and property inheritance.

function esc(text,    out, i, n, c, code) {
	out = ""
	n = length(text)
	for (i = 1; i <= n; i++) {
		c = substr(text, i, 1)
		code = byte_code[c]
		if (c == "\\")
			out = out "\\\\"
		else if (code >= 32 && code <= 126)
			out = out c
		else
			out = out "\\" sprintf("%03o", code)
	}
	return out
}

function unesc(text,    out, at) {
	out = ""
	while ((at = index(text, "\\")) > 0) {
		out = out substr(text, 1, at - 1)
		if (substr(text, at + 1, 1) == "\\") {
			out = out "\\"
			text = substr(text, at + 2)
		} else {
			out = out octal_byte[substr(text, at + 1, 3)]
			text = substr(text, at + 4)
		}
	}
	return out text
}

function same(left, right) {
	return (left "") == (right "")
}

function parent_of(name,    parent) {
	parent = name
	sub(/\/[^\/]*$/, "", parent)
	return same(parent, name) ? "" : parent
}

function load_model(file,    line, f, name, key) {
	while ((getline line < file) > 0) {
		split(line, f, "\t")
		name = unesc(f[2])
		if (f[1] == "D") {
			ds_guid[name] = f[3]
		} else if (f[1] == "V") {
			ds_volsize[name] = f[3]
		} else if (f[1] == "M") {
			creatable[name] = 1
		} else if (f[1] == "S") {
			key = name "@" unesc(f[3])
			if (!(key in snap_guid)) {
				snap_at[name, ++snap_count[name]] = unesc(f[3])
				snap_names[unesc(f[3])] = 1
			}
			snap_guid[key] = f[4]
			snap_time[key] = f[5] + 0
		} else if (f[1] == "P") {
			if (!((name, f[3]) in prop_listed)) {
				prop_listed[name, f[3]] = 1
				prop_at[name, ++prop_count[name]] = f[3]
			}
			prop_value[name, f[3]] = unesc(f[4])
			prop_source[name, f[3]] = f[5]
			known_property[f[3]] = 1
		} else if (f[1] == "X") {
			delete prop_value[name, f[3]]
			delete prop_source[name, f[3]]
		}
	}
	close(file)
}

# Sets eff_value to the value of PROPERTY on DATASET: its own row, else the
# local row of the nearest ancestor. Returns 0 when neither exists.
function effective(dataset, property,    ancestor) {
	if ((dataset, property) in prop_source) {
		eff_value = prop_value[dataset, property]
		return 1
	}
	for (ancestor = parent_of(dataset); ancestor != ""; ancestor = parent_of(ancestor)) {
		if (((ancestor, property) in prop_source) && prop_source[ancestor, property] == "local") {
			eff_value = prop_value[ancestor, property]
			return 1
		}
	}
	return 0
}

function dataset_type(name) {
	return (name in ds_volsize) ? "volume" : "filesystem"
}

# Fills row_name/row_value/row_source[1..row_count] with the `zfs get all`
# rows of one dataset: type, its own rows, rows inherited from ancestors, and
# then the volume size and block size of a volume, or the creation-time
# properties every filesystem carries.
function collect_properties(dataset,    seen, k, property, ancestor) {
	row_count = 0
	add_row("type", dataset_type(dataset), "-")
	for (k = 1; k <= prop_count[dataset]; k++) {
		property = prop_at[dataset, k]
		if ((dataset, property) in prop_source) {
			seen[property] = 1
			add_row(property, prop_value[dataset, property], prop_source[dataset, property])
		}
	}
	for (ancestor = parent_of(dataset); ancestor != ""; ancestor = parent_of(ancestor)) {
		for (k = 1; k <= prop_count[ancestor]; k++) {
			property = prop_at[ancestor, k]
			if (!(property in seen) && ((ancestor, property) in prop_source) &&
				prop_source[ancestor, property] == "local") {
				seen[property] = 1
				add_row(property, prop_value[ancestor, property], "inherited from " ancestor)
			}
		}
	}
	if (dataset in ds_volsize) {
		add_row("volsize", ds_volsize[dataset], "local")
		add_row("volblocksize", "16384", "default")
		return
	}
	add_row("casesensitivity", "sensitive", "-")
	add_row("normalization", "none", "-")
	add_row("utf8only", "off", "-")
}

function add_row(name, value, source) {
	row_name[++row_count] = name
	row_value[row_count] = value
	row_source[row_count] = source
}

# Fills sorted_ds[1..sorted_count] with the live datasets in byte order, so a
# parent always precedes its children.
function sort_datasets(    name, i, held) {
	sorted_count = 0
	for (name in ds_guid) {
		held = name ""
		for (i = ++sorted_count; i > 1 && sorted_ds[i - 1] > held; i--)
			sorted_ds[i] = sorted_ds[i - 1]
		sorted_ds[i] = held
	}
}

# Returns the depth of NAME below ROOT (0 for ROOT itself), or -1 when NAME
# is outside ROOT's tree.
function depth_below(root, name,    rest) {
	if (same(name, root))
		return 0
	if (!same(substr(name, 1, length(root) + 1), root "/"))
		return -1
	rest = substr(name, length(root) + 2)
	return gsub(/\//, "/", rest) + 1
}

# "[arg] [arg] ..." for one escaped, TAB-separated argv log line.
function render(line,    parts, n, i, out) {
	n = split(line, parts, "\t")
	out = ""
	for (i = 1; i <= n; i++)
		out = out (i > 1 ? " " : "") "[" parts[i] "]"
	return out
}

################################################################################
# zfs: the fake zfs. It answers from the model, appends its mutations to it,
# and records a violation for any operand that is not a whole generated name.

function zfs_main(    i, command) {
	state_dir = ENVIRON["ARGV_FUZZ_STATE"]
	model_file = state_dir "/model"
	word_count = ARGC - 1
	argv_line = ""
	for (i = 1; i <= word_count; i++) {
		word[i] = ARGV[i]
		ARGV[i] = ""
		argv_line = argv_line ((i > 1) ? "\t" : "") esc(word[i])
	}
	print argv_line >> (state_dir "/argv.log")
	close(state_dir "/argv.log")
	start_race(state_dir "/race")
	load_model(model_file)
	mutations = ""

	command = word[1]
	if (command == "list")
		status = zfs_list()
	else if (command == "get")
		status = zfs_get()
	else if (command == "set")
		status = zfs_set()
	else if (command == "inherit")
		status = zfs_inherit()
	else if (command == "create")
		status = zfs_create()
	else if (command == "send")
		status = zfs_send()
	else if (command == "receive" || command == "recv")
		status = zfs_receive()
	else {
		# destroy, rollback and the rest have no place in these cases.
		violation("unsupported zfs subcommand")
		status = 2
	}

	if (mutations != "") {
		printf "%s", mutations >> model_file
		close(model_file)
	}
	return status
}

# A race (black-box pins only): when the file RACE starts with this call's
# escaped argv line, the rest of it is model lines that change the model just
# before the call answers, as another process would. It fires once.
function start_race(file,    trigger, line, lines) {
	if ((getline trigger < file) <= 0 || !same(trigger, argv_line)) {
		close(file)
		return
	}
	lines = ""
	while ((getline line < file) > 0)
		lines = lines line "\n"
	close(file)
	printf "%s", lines >> model_file
	close(model_file)
	printf "" > file
	close(file)
}

function violation(message) {
	print "fake zfs: " message > "/dev/stderr"
	print message ": " render(argv_line) >> (state_dir "/violations")
	close(state_dir "/violations")
}

function mutate(kind, name, x, y, z) {
	if (kind == "D" || kind == "V")
		mutations = mutations kind "\t" esc(name) "\t" x "\n"
	else if (kind == "S")
		mutations = mutations "S\t" esc(name) "\t" esc(x) "\t" y "\t" z "\n"
	else if (kind == "P")
		mutations = mutations "P\t" esc(name) "\t" x "\t" esc(y) "\tlocal\n"
	else
		mutations = mutations "X\t" esc(name) "\t" x "\n"
}

# Every operand must be a whole generated name: a dataset the case knows, or
# one of its snapshots under a generated snapshot name. Anything else means
# an argument boundary broke on the way here.
function check_operand(name,    at, dataset) {
	if ((name in ds_guid) || (name in creatable))
		return
	at = index(name, "@")
	dataset = substr(name, 1, at - 1)
	if (at > 1 && ((dataset in ds_guid) || (dataset in creatable)) && (substr(name, at + 1) in snap_names))
		return
	violation("operand is not a generated name: [" esc(name) "]")
}

function check_operands(from,    i) {
	for (i = from; i <= word_count; i++)
		check_operand(word[i])
}

function missing(name) {
	print "cannot open '" name "': dataset does not exist" > "/dev/stderr"
	return 1
}

function usage(message) {
	print "fake zfs: usage: " message > "/dev/stderr"
	return 2
}

# Parses zfs options from word[start]: letters in WITH_VALUE take the rest of
# their cluster or the next word. Sets opt_flag[letter], opt_value[letter]
# (the last value) and pair[1..pair_count] (every -o value). Returns the
# index of the first operand, or 0 when an option value is missing.
function parse_options(start, with_value,    i, j, arg, letter, value) {
	split("", opt_flag)
	split("", opt_value)
	pair_count = 0
	for (i = start; i <= word_count; i++) {
		arg = word[i]
		if (arg == "--")
			return i + 1
		if (substr(arg, 1, 1) != "-" || arg == "-")
			return i
		for (j = 2; j <= length(arg); j++) {
			letter = substr(arg, j, 1)
			opt_flag[letter] = 1
			if (!index(with_value, letter))
				continue
			value = substr(arg, j + 1)
			if (value == "") {
				if (++i > word_count)
					return 0
				value = word[i]
			}
			opt_value[letter] = value
			if (letter == "o")
				pair[++pair_count] = value
			break
		}
	}
	return i
}

function has_word(list, item) {
	return index("," list ",", "," item ",") > 0
}

function zfs_list(    first, types, want_type, want_snap, depth, nfields, i, k, name, status, d) {
	first = parse_options(2, "odstS")
	if (!first)
		return usage("option needs a value")
	types = ("t" in opt_value) ? opt_value["t"] : "filesystem,volume"
	want_type["filesystem"] = has_word(types, "filesystem") || has_word(types, "all")
	want_type["volume"] = has_word(types, "volume") || has_word(types, "all")
	want_snap = has_word(types, "snapshot") || has_word(types, "snap") || has_word(types, "all")
	depth = ("d" in opt_value) ? opt_value["d"] + 0 : (("r" in opt_flag) ? 1000000 : -1)
	nfields = split(("o" in opt_value) ? opt_value["o"] : "name,used,avail,refer,mountpoint", field, ",")
	check_operands(first)
	sort_datasets()
	status = 0
	out_count = 0
	for (i = first; i <= word_count; i++) {
		name = word[i]
		if (index(name, "@")) {
			if (!(name in snap_guid))
				status = missing(name)
			else if (want_snap)
				out_row[++out_count] = name
			continue
		}
		if (!(name in ds_guid)) {
			status = missing(name)
			continue
		}
		for (k = 1; k <= sorted_count; k++) {
			d = depth_below(name, sorted_ds[k])
			if (d < 0)
				continue
			if (want_type[dataset_type(sorted_ds[k])] && d <= ((depth < 0) ? 0 : depth))
				out_row[++out_count] = sorted_ds[k]
			if (want_snap && d + 1 <= ((depth < 0) ? 1 : depth))
				add_snapshot_rows(sorted_ds[k])
		}
	}
	if (opt_value["s"] == "creation")
		sort_rows_by_creation()
	for (i = 1; i <= out_count; i++)
		print_list_row(out_row[i], nfields)
	return status
}

function add_snapshot_rows(dataset,    k, first, j, held) {
	first = out_count + 1
	for (k = 1; k <= snap_count[dataset]; k++) {
		held = dataset "@" snap_at[dataset, k]
		for (j = ++out_count; j > first && snap_time[out_row[j - 1]] > snap_time[held]; j--)
			out_row[j] = out_row[j - 1]
		out_row[j] = held
	}
}

function row_time(name) {
	return index(name, "@") ? snap_time[name] : 1600000000
}

function sort_rows_by_creation(    i, j, held) {
	for (i = 2; i <= out_count; i++) {
		held = out_row[i]
		for (j = i; j > 1 && row_time(out_row[j - 1]) > row_time(held); j--)
			out_row[j] = out_row[j - 1]
		out_row[j] = held
	}
}

function print_list_row(name, nfields,    line, i, f, snapshot, value) {
	snapshot = index(name, "@") > 0
	line = ""
	for (i = 1; i <= nfields; i++) {
		f = field[i]
		if (f == "name")
			value = name
		else if (f == "guid")
			value = snapshot ? snap_guid[name] : ds_guid[name]
		else if (f == "creation" || f == "createtxg")
			value = row_time(name)
		else if (f == "type")
			value = snapshot ? "snapshot" : dataset_type(name)
		else if (f == "used")
			value = "96K"
		else if (f == "avail" || f == "available")
			value = snapshot ? "-" : "1.0G"
		else if (f == "refer" || f == "referenced")
			value = "24K"
		else if (f == "mountpoint")
			value = (snapshot || (name in ds_volsize)) ? "-" : "/" name
		else if (!snapshot && effective(name, f))
			value = eff_value
		else
			value = "-"
		line = line ((i > 1) ? "\t" : "") value
	}
	print line
}

function native_property(name) {
	return has_word("type,guid,creation,createtxg,compression,casesensitivity,normalization,utf8only,volsize,volblocksize,mountpoint,atime,readonly,canmount,recordsize,used,available,referenced", name)
}

# Dataset properties only: zxfer reads no snapshot properties here, and its
# -t and -s filters would not change the rows. A state directory holding
# refuse_recursive_get (mode L) fails every -r read, as a zfs that cannot
# list the tree would, so zxfer reads each dataset alone.
function zfs_get(    first, wanted, nwanted, nfields, depth, i, k, name, status, d, refused, flag) {
	first = parse_options(2, "odts")
	if (!first || first > word_count)
		return usage("get needs a property list")
	if ("r" in opt_flag) {
		refused = (getline flag < (state_dir "/refuse_recursive_get")) >= 0
		close(state_dir "/refuse_recursive_get")
		if (refused) {
			print "fake zfs: this run refuses recursive reads" > "/dev/stderr"
			return 1
		}
	}
	check_operands(first + 1)
	nwanted = split(word[first], wanted, ",")
	for (i = 1; i <= nwanted; i++) {
		if (wanted[i] != "all" && !(wanted[i] in known_property) && !native_property(wanted[i]) &&
			!(index(wanted[i], ":") && wanted[i] ~ /^[a-z0-9:._-]+$/)) {
			print "bad property list: invalid property '" wanted[i] "'" > "/dev/stderr"
			return 2
		}
	}
	nfields = split(("o" in opt_value) ? opt_value["o"] : "name,property,value,source", field, ",")
	depth = ("d" in opt_value) ? opt_value["d"] + 0 : (("r" in opt_flag) ? 1000000 : 0)
	sort_datasets()
	status = 0
	for (i = first + 1; i <= word_count; i++) {
		name = word[i]
		if (!(name in ds_guid)) {
			status = missing(name)
			continue
		}
		for (k = 1; k <= sorted_count; k++) {
			d = depth_below(name, sorted_ds[k])
			if (d < 0 || d > depth)
				continue
			collect_properties(sorted_ds[k])
			print_get_rows(sorted_ds[k], wanted, nwanted, nfields)
		}
	}
	return status
}

function print_get_rows(name, wanted, nwanted, nfields,    i, k, found) {
	for (i = 1; i <= nwanted; i++) {
		if (wanted[i] == "all") {
			for (k = 1; k <= row_count; k++)
				print_get_row(name, row_name[k], row_value[k], row_source[k], nfields)
			continue
		}
		found = 0
		for (k = 1; k <= row_count && !found; k++) {
			if (row_name[k] == wanted[i]) {
				print_get_row(name, row_name[k], row_value[k], row_source[k], nfields)
				found = 1
			}
		}
		if (!found)
			print_get_row(name, wanted[i], "-", "-", nfields)
	}
}

# One `zfs get` row: the value is printed raw, tabs and newlines included,
# exactly as zfs does.
function print_get_row(name, property, value, source, nfields,    line, i, f) {
	line = ""
	for (i = 1; i <= nfields; i++) {
		f = field[i]
		if (i > 1)
			line = line "\t"
		if (f == "name")
			line = line name
		else if (f == "property")
			line = line property
		else if (f == "value")
			line = line value
		else if (f == "source")
			line = line source
		else
			line = line "-"
	}
	print line
}

# A property argument must name a property the case knows; a boundary that
# broke inside a value could otherwise pass as another property.
function check_property_name(property) {
	if ((property in known_property) || native_property(property))
		return 1
	violation("unknown property: [" esc(property) "]")
	return 0
}

# zfs set takes property=value words up to the first word without "=", and
# dataset operands after it.
function zfs_set(    first, i, k, n, eq, status) {
	first = 2
	while (first <= word_count && index(word[first], "="))
		first++
	check_operands(first)
	n = 0
	for (i = 2; i < first; i++) {
		eq = index(word[i], "=")
		set_name[++n] = substr(word[i], 1, eq - 1)
		set_value[n] = substr(word[i], eq + 1)
		if (!check_property_name(set_name[n]))
			return 1
	}
	if (n == 0 || first > word_count)
		return usage("set needs property=value and a dataset")
	status = 0
	for (i = first; i <= word_count; i++) {
		if (!(word[i] in ds_guid)) {
			status = missing(word[i])
			continue
		}
		for (k = 1; k <= n; k++)
			mutate("P", word[i], set_name[k], set_value[k])
	}
	return status
}

function zfs_inherit(    first, i, status) {
	first = parse_options(2, "")
	if (!first || first >= word_count)
		return usage("inherit needs a property and a dataset")
	check_operands(first + 1)
	if (!check_property_name(word[first]))
		return 1
	status = 0
	for (i = first + 1; i <= word_count; i++) {
		if (!(word[i] in ds_guid))
			status = missing(word[i])
		else
			mutate("X", word[i], word[first])
	}
	return status
}

function zfs_create(    first, name, ancestor, k, eq, property) {
	first = parse_options(2, "oV")
	if (first)
		check_operands(first)
	if (!first || first != word_count)
		return usage("create needs exactly one dataset")
	name = word[word_count]
	if (name in ds_guid) {
		print "cannot create '" name "': dataset already exists" > "/dev/stderr"
		return 1
	}
	for (k = 1; k <= pair_count; k++) {
		eq = index(pair[k], "=")
		if (eq < 2)
			return usage("-o needs property=value")
		if (!check_property_name(substr(pair[k], 1, eq - 1)))
			return 1
	}
	for (ancestor = parent_of(name); ancestor != "" && !(ancestor in ds_guid); ancestor = parent_of(ancestor)) {
		if (!("p" in opt_flag))
			return missing(ancestor)
		mutate("D", ancestor, "3000000000000000001")
	}
	if (ancestor == "")
		return missing(name)
	mutate("D", name, "3000000000000000001")
	if ("V" in opt_value)
		mutate("V", name, opt_value["V"])
	for (k = 1; k <= pair_count; k++) {
		eq = index(pair[k], "=")
		property = substr(pair[k], 1, eq - 1)
		if (!has_word("casesensitivity,normalization,utf8only", property))
			mutate("P", name, property, substr(pair[k], eq + 1))
	}
	return 0
}

# The stream is escaped text: a header naming the source dataset, "V volsize"
# for a volume, "B guid" for an incremental base, and one "S snap guid time"
# line per snapshot.
function zfs_send(    first, target, dataset, base, at, k, name, from_time) {
	first = parse_options(2, "iItX")
	if (first)
		check_operands(first)
	base = ("I" in opt_value) ? opt_value["I"] : opt_value["i"]
	if (base != "" && substr(base, 1, 1) != "@")
		check_operand(base)
	if (!first || first != word_count)
		return usage("send needs exactly one snapshot")
	target = word[word_count]
	if (!(target in snap_guid))
		return missing(target)
	at = index(target, "@")
	dataset = substr(target, 1, at - 1)
	if (substr(base, 1, 1) == "@")
		base = dataset base
	if (base != "") {
		if (!(base in snap_guid) || !same(substr(base, 1, at), dataset "@") || snap_time[base] >= snap_time[target])
			return usage("bad incremental source: " base)
	}
	if ("n" in opt_flag)
		return 0
	print "ZXFERFUZZSTREAM\t" esc(dataset)
	if (dataset in ds_volsize)
		print "V\t" ds_volsize[dataset]
	if (base != "")
		print "B\t" snap_guid[base]
	from_time = ("I" in opt_value) ? snap_time[base] : snap_time[target] - 1
	for (k = 1; k <= snap_count[dataset]; k++) {
		name = dataset "@" snap_at[dataset, k]
		if (snap_time[name] > from_time && snap_time[name] <= snap_time[target])
			print "S\t" esc(snap_at[dataset, k]) "\t" snap_guid[name] "\t" snap_time[name]
	}
	return 0
}

# Reads the whole stream from stdin, then applies it like zfs receive: an
# incremental needs its base as the target's newest snapshot, and a full
# stream a missing target (or an empty one under -F); an existing target
# must have the stream's type.
function zfs_receive(    first, target, line, f, header, stream_volsize, base, n, k, newest) {
	first = parse_options(2, "ox")
	if (first)
		check_operands(first)
	if (!first || first != word_count)
		return usage("receive needs exactly one target")
	target = word[word_count]
	header = ""
	stream_volsize = ""
	base = ""
	n = 0
	while ((getline line) > 0) {
		split(line, f, "\t")
		if (header == "")
			header = f[1]
		else if (f[1] == "V")
			stream_volsize = f[2]
		else if (f[1] == "B")
			base = f[2]
		else if (f[1] == "S") {
			recv_snap[++n] = unesc(f[2])
			recv_guid[n] = f[3]
			recv_time[n] = f[4]
		}
	}
	if (header != "ZXFERFUZZSTREAM" || n == 0) {
		print "cannot receive: invalid stream (bad magic number)" > "/dev/stderr"
		return 1
	}
	if ((target in ds_guid) && (target in ds_volsize) != (stream_volsize != "")) {
		print "cannot receive: destination " target " is a " dataset_type(target) \
			", the stream is not" > "/dev/stderr"
		return 1
	}
	if (base != "") {
		if (!(target in ds_guid))
			return missing(target)
		newest = target "@" snap_at[target, snap_count[target]]
		if (!snap_count[target] || !same(snap_guid[newest], base)) {
			print "cannot receive incremental stream: destination " target " has been modified" > "/dev/stderr"
			return 1
		}
	} else if (target in ds_guid) {
		if (!("F" in opt_flag) || snap_count[target] > 0) {
			print "cannot receive new filesystem stream: destination '" target "' exists" > "/dev/stderr"
			return 1
		}
	} else if (!(parent_of(target) in ds_guid)) {
		return missing(parent_of(target))
	} else {
		mutate("D", target, "4000000000000000001")
		if (stream_volsize != "")
			mutate("V", target, stream_volsize)
	}
	for (k = 1; k <= n; k++)
		mutate("S", target, recv_snap[k], recv_guid[k], recv_time[k])
	return 0
}
