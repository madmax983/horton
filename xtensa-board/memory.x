/* Linker script for the horton ESP32-S3 board smoke (silicon).
 *
 * The ROM bootloader loads the image's segments from flash offset 0x0
 * and jumps to ENTRY(_start); there is no second-stage bootloader.
 *
 * Everything lives in SRAM1. The same SRAM appears twice: on the
 * instruction bus at 0x4037_8000 (IRAM, executable, 32-bit aligned
 * access only) and on the data bus at 0x3FC8_8000 (DRAM, any access
 * width), 0x6F_0000 apart. Code and its literal pools go through IRAM;
 * everything read or written by byte (strings, statics, .bss) goes
 * through DRAM, starting at the DRAM alias of the first byte after the
 * code, so the two never share SRAM.
 *
 * SRAM0 (0x4037_0000 .. 0x4037_8000) is left alone because the
 * instruction cache can own it, and SRAM2 (DRAM 0x3FCF_0000 and up)
 * because the data cache and the ROM can.
 *
 *   IRAM 0x4037_8000 ..          code (.literal, .text)
 *   DRAM (alias of code end) ..  .rodata, .data, .bss, up to 0x3FCE_0000
 *   DRAM 0x3FCE_0000 .. 0x3FCF_0000  stack, grows down (64 KiB)
 *
 * The ROM uses DRAM 0x3FCD_7E00 .. 0x3FCE_9704 only in download mode,
 * its stack at 0x3FCE_9710 .. 0x3FCE_B710 while it loads us, and keeps
 * its .bss/.data at 0x3FCE_D710 .. 0x3FCF_0000. The ASSERT below keeps
 * the loaded image (and .bss) under DRAM 0x3FCE_0000, below the ROM's
 * stack, so loading never overwrites the loader. The stack reuses ROM
 * memory: nothing here calls into the ROM, and _start stops the ROM's
 * register windows from being spilled.
 *
 * Xtensa code loads constants with PC-relative `l32r`, whose pools live in
 * `.literal*` sections: every literal must be placed BEFORE the code that
 * loads it.
 */

ENTRY(_start);

_stack_bottom = 0x3FCE0000;
_stack_top = 0x3FCEFFF0;

/* IRAM address minus DRAM address of the same SRAM1 byte. */
_iram_dram_offset = 0x6F0000;

SECTIONS
{
    . = 0x40378000;
    .text : ALIGN(4)
    {
        _image_start = .;
        *(.literal .literal.*);
        *(.text .text.*);
        _text_end = .;
    }

    /* Continue on the data bus, in the SRAM right after the code. */
    . = ALIGN(_text_end - _iram_dram_offset, 16);
    _data_start = .;

    .rodata : ALIGN(4)
    {
        *(.rodata .rodata.*);
    }

    .data : ALIGN(4)
    {
        *(.data .data.*);
        _image_end = .;
    }

    /* NOLOAD: the ROM does not zero it; board_main zeroes
       _bss_start.._bss_end before any static in it is read. */
    .bss (NOLOAD) : ALIGN(4)
    {
        _bss_start = .;
        *(.bss .bss.*);
        *(COMMON);
        _bss_end = .;
    }

    /DISCARD/ :
    {
        *(.comment .comment.*)
        *(.note .note.*)
    }
}

ASSERT(_bss_end <= _stack_bottom, "board image overflows SRAM1 below the stack");
