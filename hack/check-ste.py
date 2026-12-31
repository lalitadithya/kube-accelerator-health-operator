#!/usr/bin/env python3
"""Check the comments and the docs against the ASD-STE100 writing rules and the doc rules of the repository.

Usage:
    hack/check-ste.py [--warnings] PATH...         check these files, or the files of these folders
    hack/check-ste.py [--warnings] --changed BASE  check the files that differ from BASE, and the new files

With --changed, the script asks git for the files that differ from the merge base of BASE and HEAD, also the files
that you did not commit, and for the new files that git does not ignore. "make check-ste" runs it with BASE main.

A comment block is a run of comment lines: // in Go, # in YAML, Makefile, Tiltfile, Dockerfile, shell and Python.
A block is also one /* */ comment, or one comment at the end of a line of code. In a Markdown file, a block is a
paragraph, a list item, or a run of comments in a shell code block. Headings, tables and code are not prose.

Errors (exit status 1; the exit status is 2 when git fails or an argument is wrong):
  words      a block has more than 100 words: more than about 1 minute to read
  long       a sentence has more than 25 words: the STE limit of a description
  ing        a word ends in -ing (STE: no -ing forms), and it is not a technical name
  passive    a passive with "by" (STE: active voice)
  docwords   a doc.go has more than 200 words of prose: more than about 2 minutes to read
  multiline  a Go comment of two or more lines of prose comes just before code, outside doc.go: a doc comment has
             one line, and a function body has no comments

Warnings (only with --warnings): the other passive forms (is, are, was, were, be, been + -ed or -en).

The checks skip generated files, directives (//go:, //nolint, renovate:), markers (// +kubebuilder) and the trace
lines of ported code, such as "// NVSentinel: <path>: <name>". Write a technical name in backticks, or as a Go doc link such
as [Reconciler], and the -ing check skips it. The script uses only the Python standard library.
"""
import os
import re
import subprocess
import sys

MAX_BLOCK_WORDS = 100
MAX_SENTENCE_WORDS = 25
MAX_DOC_GO_WORDS = 200

# Common words that end in `ing`, but are not a form of a verb.
ING_ALLOW = {
    "during", "string", "strings", "thing", "things", "nothing", "something",
    "anything", "everything", "ring", "king", "spring", "wing", "sibling",
    "siblings", "ceiling", "bring",
}
# Technical names that end in `ing`: API values, Kubernetes and Go names.
ING_TECH = {
    "pending", "running", "imagepullbackoff", "logging", "tracing", "ping",
    "kubebuilder", "padding", "binding", "bindings", "rolebinding",
    "clusterrolebinding", "rolebindings", "clusterrolebindings", "settings",
    "training",
}
GO_EXT = {".go"}
HASH_NAMES = {"Makefile", "Tiltfile", "Dockerfile", ".ctlptl.yaml", ".gitignore"}
HASH_EXT = {".yaml", ".yml", ".tpl", ".txt", ".mk", ".sh", ".py"}
SKIP_DIRS = {".git", "vendor", "crds", "node_modules", "bin", "testdata"}

# A trace line names the source of ported code. It is not prose.
TRACE = re.compile(r"^(NVSentinel|Kubernetes|metrics-server|etcd|porcupine): \S")
LIST_MARK = re.compile(r"^\s*([-*]|\d+\.)\s+")
CODE_SPAN = re.compile(r"`[^`]*`")
DOC_LINK = re.compile(r"\[[^\]\s]+\]")
URL = re.compile(r"https?://\S+")


def is_generated(path, text):
    return (path.endswith(".pb.go") or os.path.basename(path).startswith("zz_generated")
            or "Code generated" in text[:400])


def is_directive(body):
    """Report whether the text after // is a directive or a marker, which is not prose."""
    if body.startswith(("go:", "nolint", "export ", "line ")):
        return True
    body = body[1:] if body.startswith(" ") else body
    return body.startswith(("+", "nolint", "renovate:"))


def comment_text_go(line):
    s = line.strip()
    if not s.startswith("//"):
        return None
    body = s[2:]
    if is_directive(body):
        return ""
    body = body[1:] if body.startswith(" ") else body
    if TRACE.match(body):
        return ""
    return body


def blocks_go(text):
    """Yield (line number, text) for each comment block of a Go file."""
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()
        if stripped.startswith("/*"):
            start = i
            chunk = []
            while i < len(lines):
                chunk.append(lines[i])
                if "*/" in lines[i]:
                    break
                i += 1
            body = "\n".join(chunk).strip()
            body = body[2:]
            body = body[: body.rfind("*/")] if "*/" in body else body
            yield start + 1, body
            i += 1
            continue
        if stripped.startswith("//"):
            start = i
            parts = []
            while i < len(lines) and lines[i].strip().startswith("//"):
                body = comment_text_go(lines[i])
                if body:
                    parts.append(body)
                elif parts:
                    yield start + 1, "\n".join(parts)
                    parts = []
                    start = i + 1
                i += 1
            if parts:
                body = "\n".join(parts)
                # A doc comment starts with the name that it documents: that name is not prose.
                decl = lines[i] if i < len(lines) else ""
                first = body.split(None, 1)
                if first and re.search(r"\b" + re.escape(first[0]) + r"\b", decl):
                    body = "X " + (first[1] if len(first) > 1 else "")
                yield start + 1, body
            continue
        # A comment at the end of a line of code. A rough check skips the "//" of a string or a URL.
        m = re.search(r"\s//\s?(.*)$", line)
        if m and line.count('"') % 2 == 0 and "://" not in line[: m.start() + 3]:
            body = m.group(1)
            if body and not body.startswith(("nolint", "+")):
                yield i + 1, body
        i += 1


def blocks_hash(text):
    """Yield (line number, text) for each comment block of a file with # comments. An empty comment line ends a
    block."""
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        s = lines[i].strip()
        if s.startswith("#") and not s.startswith("#!"):
            start = i
            parts = []
            while i < len(lines) and lines[i].strip().startswith("#") and not lines[i].strip().startswith("#!"):
                body = lines[i].strip().lstrip("#").strip()
                if not body and parts:
                    yield start + 1, "\n".join(parts)
                    parts = []
                if not body or TRACE.match(body) or body.startswith("renovate:"):
                    start = i + 1 if not parts else start
                else:
                    parts.append(body)
                i += 1
            if parts:
                yield start + 1, "\n".join(parts)
            continue
        m = re.search(r"\{\{-?\s*/\*(.*?)\*/\s*-?\}\}", lines[i])
        if m:
            yield i + 1, m.group(1).strip()
        i += 1


def blocks_md(text):
    """Yield (line number, text) for each paragraph and list item of a Markdown file, and each comment of its shell
    code blocks. Headings, tables, HTML and the other code lines are not prose."""
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        s = lines[i].strip()
        if s.startswith("```"):
            lang = s[3:].strip()
            i += 1
            start, parts = None, []
            while i < len(lines) and not lines[i].strip().startswith("```"):
                c = lines[i].strip()
                if lang in ("bash", "sh", "shell", "") and c.startswith("#") and not c.startswith("#!"):
                    if start is None:
                        start = i + 1
                    parts.append(c.lstrip("#").strip())
                elif parts:
                    yield start, "\n".join(parts)
                    start, parts = None, []
                i += 1
            if parts:
                yield start, "\n".join(parts)
            i += 1
            continue
        if not s or s.startswith(("#", "|", "<", "[!")):
            i += 1
            continue
        start, parts = i + 1, []
        while i < len(lines):
            s = lines[i].strip()
            if not s or s.startswith(("```", "#", "|", "<")):
                break
            if parts and re.match(r"^([-*]|\d+\.)\s+", s):
                break
            parts.append(re.sub(r"^>\s?", "", s))
            i += 1
        para = " ".join(parts)
        para = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", para)
        para = re.sub(r"<https?://[^>]+>", "X", para)
        yield start, para


def prose_of(body):
    text = re.sub(r"```.*?```", " ", body, flags=re.S)
    kept = []
    for line in text.splitlines():
        # Indented code, list markers and URLs are not prose.
        if line.startswith(("\t", "    ")):
            continue
        line = LIST_MARK.sub("", line)
        kept.append(line)
    text = " ".join(kept)
    text = CODE_SPAN.sub("X", text)
    # Go doc links name identifiers: [Matching], [v1alpha1.Incident].
    text = DOC_LINK.sub("X", text)
    text = URL.sub("X", text)
    return text


def is_identifier(word):
    return bool(re.search(r"[a-z][A-Z]|[A-Z]{2}|[_./]|\d", word))


def go_comments(text):
    """Yield (line number, comment, own line) for each comment of a Go file. Own line tells that no code comes
    before the comment on its line."""
    i, n, line, line_start = 0, len(text), 1, 0
    while i < n:
        c = text[i]
        if c == "\n":
            line += 1
            i += 1
            line_start = i
        elif text.startswith("//", i):
            end = text.find("\n", i)
            end = n if end < 0 else end
            yield line, text[i:end], not text[line_start:i].strip()
            i = end
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            end = n if end < 0 else end + 2
            yield line, text[i:end], not text[line_start:i].strip()
            line += text.count("\n", i, end)
            i = end
        elif c == "`":
            end = text.find("`", i + 1)
            end = n if end < 0 else end
            line += text.count("\n", i, end)
            i = end + 1
        elif c in "\"'":
            i += 1
            while i < n and text[i] not in (c, "\n"):
                i += 2 if text[i] == "\\" else 1
            i += 1
        else:
            i += 1


def prose_lines(comment, rel):
    """Return the lines of prose of one Go comment: no directives, no trace lines and no empty lines."""
    if comment.startswith("/*"):
        return [ln for ln in comment[2:].rstrip("/").rstrip("*").splitlines() if ln.strip()]
    body = comment[2:]
    if is_directive(body):
        return []
    body = body[1:] if body.startswith(" ") else body
    if not body.strip() or TRACE.match(body):
        return []
    if "pkg/cache/" in rel.replace(os.sep, "/") and body.startswith("needed by "):
        return []
    return [body]


def doc_go_words(text):
    """Return the number of words of prose of the comments of a doc.go: no directives, no trace lines, no indented
    code, and one word for each code span, doc link and URL."""
    words = 0
    for _, comment, _ in go_comments(text):
        if comment.startswith("//") and (is_directive(comment[2:]) or TRACE.match(comment[2:].lstrip(" "))):
            continue
        for line in comment.splitlines():
            line = line[2:] if line.startswith(("//", "/*")) else line
            line = line[1:] if line.startswith(" ") else line
            line = line[:-2] if line.endswith("*/") else line
            if line.startswith(("\t", "    ")):
                continue
            line = LIST_MARK.sub("", line)
            line = CODE_SPAN.sub("X", line)
            line = DOC_LINK.sub("X", line)
            line = URL.sub("X", line)
            words += len(line.split())
    return words


def multiline_comments(text, rel):
    """Yield (line number, lines of prose) for each group of comment lines with two or more lines of prose that comes
    just before a line of code."""
    lines = text.splitlines()
    group_start, group_end, prose = None, None, 0
    for line_no, comment, own_line in go_comments(text):
        if not own_line:
            continue
        if group_end is not None and line_no == group_end + 1:
            group_end = line_no + comment.count("\n")
            prose += len(prose_lines(comment, rel))
            continue
        if group_start is not None and prose > 1 and code_follows(lines, group_end):
            yield group_start, prose
        group_start, group_end = line_no, line_no + comment.count("\n")
        prose = len(prose_lines(comment, rel))
    if group_start is not None and prose > 1 and code_follows(lines, group_end):
        yield group_start, prose


def code_follows(lines, last_line):
    """Report whether the line after last_line is code: not empty and not a comment."""
    if last_line >= len(lines):
        return False
    s = lines[last_line].strip()
    return bool(s) and not s.startswith(("//", "/*"))


def check(path, rel, warnings, out):
    try:
        text = open(path, encoding="utf-8").read()
    except (UnicodeDecodeError, OSError):
        return 0
    if is_generated(path, text):
        return 0
    name = os.path.basename(path)
    ext = os.path.splitext(path)[1]
    errors = 0
    if ext in GO_EXT:
        blocks = blocks_go(text)
        if name == "doc.go":
            n = doc_go_words(text)
            if n > MAX_DOC_GO_WORDS:
                out.append(f"{rel}:1: docwords: {n} words of prose in doc.go (max {MAX_DOC_GO_WORDS})")
                errors += 1
        else:
            for line_no, n in multiline_comments(text, rel):
                out.append(f"{rel}:{line_no}: multiline: {n} lines of prose before code (max 1)")
                errors += 1
    elif name in HASH_NAMES or ext in HASH_EXT:
        blocks = blocks_hash(text)
    elif ext == ".md":
        blocks = blocks_md(text)
    else:
        return 0
    for line_no, body in blocks:
        prose = prose_of(body)
        words = prose.split()
        if not words:
            continue
        if len(words) > MAX_BLOCK_WORDS:
            out.append(f"{rel}:{line_no}: words: {len(words)} words in one block (max {MAX_BLOCK_WORDS})")
            errors += 1
        for sent in re.split(r"(?<=[.!?;:])\s+", prose):
            n = len(sent.split())
            if n > MAX_SENTENCE_WORDS:
                out.append(f"{rel}:{line_no}: long: {n} words: {sent[:90]}...")
                errors += 1
        tokens = re.findall(r"[A-Za-z][A-Za-z0-9_./-]*", prose)
        for tok in tokens:
            word = tok.strip("./-")
            if not word.lower().endswith("ing") or is_identifier(word):
                continue
            if word.lower() in ING_ALLOW or word.lower() in ING_TECH:
                continue
            out.append(f"{rel}:{line_no}: ing: {word}")
            errors += 1
        for m in re.finditer(r"\b(?:is|are|was|were|be|been|being)\s+(?:not\s+)?(\w+(?:ed|en))\s+by\b", prose):
            out.append(f"{rel}:{line_no}: passive: {m.group(0)}")
            errors += 1
        if warnings:
            for m in re.finditer(r"\b(?:is|are|was|were|be|been|being)\s+(?:not\s+)?\w+(?:ed|en)\b", prose):
                if not m.group(0).endswith(("open", "often", "then", "when", "even", "seen")):
                    out.append(f"{rel}:{line_no}: warning passive: {m.group(0)}")
    return errors


def git(root, *args):
    result = subprocess.run(["git", *args], cwd=root, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"git {' '.join(args)} failed: {result.stderr.strip()}", file=sys.stderr)
        sys.exit(2)
    return result.stdout


def changed_files(base):
    """Return the files that differ from the merge base of base and HEAD, and the new files that git does not
    ignore. The files of the folders of SKIP_DIRS, such as the generated CRDs, are not in the list."""
    root = git(".", "rev-parse", "--show-toplevel").strip()
    merge_base = git(root, "merge-base", base, "HEAD").strip()
    names = git(root, "diff", "--name-only", "--diff-filter=d", merge_base).splitlines()
    names += git(root, "ls-files", "--others", "--exclude-standard", "--full-name").splitlines()
    kept = {name for name in names if name and not SKIP_DIRS.intersection(name.split("/")[:-1])}
    return sorted(os.path.join(root, name) for name in kept)


def main():
    args = sys.argv[1:]
    warnings = "--warnings" in args
    args = [a for a in args if a != "--warnings"]
    if "--changed" in args:
        at = args.index("--changed")
        if at + 1 >= len(args):
            print("--changed needs a base, such as main", file=sys.stderr)
            sys.exit(2)
        paths = changed_files(args[at + 1])
        args = args[:at] + args[at + 2:] + paths
        if not paths:
            print("no changed files")
    elif not args:
        args = ["."]
    out = []
    errors = 0
    for root in args:
        if os.path.isfile(root):
            errors += check(root, os.path.relpath(root), warnings, out)
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS]
            for f in sorted(filenames):
                p = os.path.join(dirpath, f)
                errors += check(p, os.path.relpath(p), warnings, out)
    if out:
        print("\n".join(out))
    print(f"errors: {errors}")
    if errors:
        print("Fix each error: write shorter sentences and blocks, use the active voice, and put each technical name "
              "in backticks.")
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()
