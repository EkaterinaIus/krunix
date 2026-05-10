# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository Contents

This repository contains a single document: `Curs_Unix.doc` — a Russian-language Unix course (21 pages, ~6000 words). It is a Microsoft Word 97-2003 binary format (`.doc`), not `.docx`.

There is no source code, build system, or test suite in this repository.

## Working with the Document

The `.doc` file cannot be read directly by most CLI tools. To inspect or convert its content:

- **LibreOffice** (if installed): `libreoffice --headless --convert-to txt Curs_Unix.doc`
- **python-docx** does not support the old binary `.doc` format — it requires `.docx`.
- **catdoc** (if installed): `catdoc Curs_Unix.doc`

To convert to a modern format, open in LibreOffice or Microsoft Word and save as `.docx` or `.txt`.
