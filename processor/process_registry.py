"""Find installed processor classes without importing their source files."""
import ast
from pathlib import Path


def processor_sources(directory, package):
    for source in (Path(directory) / package).glob('*.py'):
        for node in ast.parse(source.read_text(encoding='utf-8'), filename=str(source)).body:
            if isinstance(node, ast.ClassDef):
                yield source, node.name
