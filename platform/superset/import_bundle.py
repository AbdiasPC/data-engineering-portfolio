"""Import the retail dashboards bundle, overwriting what's already there.

`superset import-dashboards` only overwrites the dashboards themselves and
keeps existing charts and datasets as they were, so a changed measure or
chart wouldn't show up. This uses Superset's assets import instead (the
command behind its "import assets" API), which updates the database
connection, datasets, charts and dashboards together. Usage, inside the
container: python import_bundle.py /app/bi/bundle.zip
"""

import sys
import zipfile

from superset.app import create_app

app = create_app()


def main(path: str) -> None:
    from superset.commands.importers.v1.assets import ImportAssetsCommand

    with zipfile.ZipFile(path) as bundle:
        # paths inside the bundle start with its root folder; the command expects them without
        contents = {
            name.split("/", 1)[1]: bundle.read(name).decode()
            for name in bundle.namelist()
            if "/" in name and not name.endswith("/")
        }
    ImportAssetsCommand(contents).run()
    dashboards = sum(1 for name in contents if name.startswith("dashboards/"))
    charts = sum(1 for name in contents if name.startswith("charts/"))
    print(f"Imported {dashboards} dashboards and {charts} charts from {path}")


if __name__ == "__main__":
    from superset.extensions import security_manager
    from superset.utils.core import override_user

    with app.test_request_context(), override_user(security_manager.find_user("admin")):
        main(sys.argv[1])
