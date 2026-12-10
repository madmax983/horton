/* Linker script for the horton ESP32-S3 board smoke (silicon).
 *
 * The ROM bootloader loads the image's segments from flash offset 0x0
 * and jumps to ENTRY(_start); there is no second-stage bootloader.
 *
 * Everything lives in SRAM1, reached through the IRAM bus (executable).
 * SRAM0 (0x4037_0000 .. 0x4037_8000) is left alone because the
 * instruction cache can own it, and SRAM2 (0x3FCF_0000 and up) because
 * the data cache and the ROM can. The QEMU smoke (xtensa-smoke/) starts
 * at SRAM0; on silicon this is the conservative layout.
 *
 *   0x4037_8000 .. 0x403D_0000  code, rodata, data, bss   (352 KiB)
 *   0x3FCE_0000 .. 0x3FCF_0000  stack, grows down          (64 KiB)
 *
 * (IRAM 0x403D_0000 is the same SRAM as DRAM 0x3FCE_0000.)
 *
 * The ROM uses DRAM 0x3FCD_7E00 .. 0x3FCE_9704 only in download mode,
 * its stack at 0x3FCE_9710 .. 0x3FCE_B710 while it loads us, and keeps
 * its .bss/.data at 0x3FCE_D710 .. 0x3FCF_0000. The ASSERT below keeps
 * the loaded image (and .bss) under DRAM 0x3FCE_0000, below the ROM's
 * stack, so loading never overwrites the loader.
 * The stack reuses ROM memory: nothing here calls into the ROM, and
 * _start stops the ROM's register windows from being spilled.
 *
 * Xtensa code loads constants with PC-relative `l32r`, whose pools live in
 * `.literal*` sections: every literal must be placed BEFORE the code that
 * loads it.
 */

ENTRY(_start);

MEMORY
{
    IRAM : ORIGIN = 0x40378000, LENGTH = 0x58000
}

_stack_bottom = 0x3FCE0000;
_stack_top = 0x3FCEFFF0;

SECTIONS
{
    .text : ALIGN(4)
    {
        _image_start = .;
        *(.literal .literal.*);
        *(.text .text.*);
        *(.rodata .rodata.*);
        *(.data .data.*);
        _image_end = .;
    } > IRAM

    /* NOLOAD: the ROM does not zero it; _start's callee zeroes
       _bss_start.._bss_end before any static is read. */
    .bss (NOLOAD) : ALIGN(4)
    {
        _bss_start = .;
        *(.bss .bss.*);
        *(COMMON);
        _bss_end = .;
    } > IRAM

    /DISCARD/ :
    {
        *(.comment .comment.*)
        *(.note .note.*)
    }
}

ASSERT(_bss_end <= 0x403D0000, "board image overflows SRAM1 below the stack");
