"""PyInstaller entry point — keeps the exe build decoupled from entry-point
resolution. End users on Windows run SpreadWire.exe; everyone else uses the
`spread-wire` console script."""

from spread_wire.cli import main

if __name__ == "__main__":
   main()
