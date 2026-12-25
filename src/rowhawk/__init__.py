"""RowHawk: add a data pipeline by adding a row.

rowhawk.spec, rowhawk.sqlgen and rowhawk.govern are shared. rowhawk.control never touches data. rowhawk.data never touches the control
database: it only talks to the control plane through a client with four calls.
"""
__version__ = "0.4.1"
