.intel_syntax noprefix
.text
.global swtch_in

# rdi == old ctx
# rsi == new ctx
swtch_in:
    # save old ctx
    mov     [rdi], rbx
    mov     [rdi+8], rsp
    mov     [rdi+16], rbp
    mov     [rdi+24], r12
    mov     [rdi+32], r13
    mov     [rdi+40], r14
    mov     [rdi+48], r15

	movdqu  [rdi+56], xmm8
    movdqu  [rdi+64], xmm9
    movdqu  [rdi+72], xmm10
    movdqu  [rdi+80], xmm11
    movdqu  [rdi+88], xmm12
    movdqu  [rdi+96], xmm13
    movdqu  [rdi+104], xmm14
    movdqu  [rdi+112], xmm15

    # save rflags
    pushfq
    pop     QWORD PTR [rdi+120]

    # switch in new ctx
    mov     rbx, [rsi]
    mov     rsp, [rsi+8]
    mov     rbp, [rsi+16]
    mov     r12, [rsi+24]
    mov     r13, [rsi+32]
    mov     r14, [rsi+40]
    mov     r15, [rsi+48]

	movdqu  xmm8,  [rsi+56]
    movdqu  xmm9,  [rsi+64]
    movdqu  xmm10, [rsi+72]
    movdqu  xmm11, [rsi+80]
    movdqu  xmm12, [rsi+88]
    movdqu  xmm13, [rsi+96]
    movdqu  xmm14, [rsi+104]
    movdqu  xmm15, [rsi+112]

    # restore rflags
    mov     rax, [rsi+120]
    push    rax
    popfq

	# restore rdi (Client struct pointer)
	mov		rdi, [rsi+128]

	# assuming the new ctx rip is on the stack
    ret

