"""Send files to the Windows Recycle Bin through the Windows Shell."""

import ctypes as ct
import os
from ctypes import wintypes as wt
from pathlib import Path
from uuid import UUID


class _GUID(ct.Structure):
    _fields_ = [("bytes", ct.c_ubyte * 16)]


def _guid(value: str) -> _GUID:
    return _GUID.from_buffer_copy(UUID(value).bytes_le)


def _check(result: int) -> None:
    if result < 0:
        raise OSError(f"Windows Shell HRESULT {result & 0xFFFFFFFF:#010x}")


def _method(pointer, index, result_type, *argument_types):
    table = ct.cast(pointer, ct.POINTER(ct.POINTER(ct.c_void_p))).contents
    return ct.WINFUNCTYPE(result_type, ct.c_void_p, *argument_types)(table[index])


def recycle_files(paths: list[Path]) -> None:
    if os.name != "nt":
        raise OSError("Windows Recycle Bin is unavailable")
    files = [path.absolute() for path in paths]
    if not all(path.is_file() and not path.is_symlink() for path in files):
        raise OSError("Only regular files can be recycled")
    if not files:
        return

    ole = ct.windll.ole32
    shell = ct.windll.shell32
    operation = ct.c_void_p()
    operation_class = _guid("3ad05575-8857-4850-9277-11b85bdb8e09")
    operation_interface = _guid("947aab5f-0a5c-4c13-b4d6-4bf7836fc9f8")
    item_interface = _guid("43826d1e-e718-42ee-bc55-a1e261c37bfe")
    create_item = shell.SHCreateItemFromParsingName
    create_item.argtypes = (wt.LPCWSTR, ct.c_void_p, ct.POINTER(_GUID), ct.POINTER(ct.c_void_p))
    create_item.restype = ct.c_long

    _check(ole.CoInitializeEx(None, 2))  # COINIT_APARTMENTTHREADED
    try:
        _check(ole.CoCreateInstance(
            ct.byref(operation_class), None, 1, ct.byref(operation_interface), ct.byref(operation),
        ))
        try:
            # FOFX_RECYCLEONDELETE | FOFX_EARLYFAILURE | FOF_NOERRORUI | FOF_SILENT
            _check(_method(operation, 5, ct.c_long, wt.DWORD)(operation, 0x00180404))
            for path in files:
                item = ct.c_void_p()
                _check(create_item(str(path), None, ct.byref(item_interface), ct.byref(item)))
                try:
                    # IFileOperation::DeleteItem
                    _check(_method(operation, 18, ct.c_long, ct.c_void_p, ct.c_void_p)(operation, item, None))
                finally:
                    _method(item, 2, wt.ULONG)(item)  # IUnknown::Release

            _check(_method(operation, 21, ct.c_long)(operation))  # PerformOperations
            aborted = wt.BOOL()
            _check(_method(operation, 22, ct.c_long, ct.POINTER(wt.BOOL))(operation, ct.byref(aborted)))
            if aborted.value or any(path.exists() for path in files):
                raise OSError("Windows Shell did not recycle all requested files")
        finally:
            _method(operation, 2, wt.ULONG)(operation)
    finally:
        ole.CoUninitialize()
