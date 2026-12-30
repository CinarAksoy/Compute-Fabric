//go:build windows

package main

import (
	"context"
	"errors"
	"os/exec"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/CinarAksoy/Compute-Fabric/apps/tray"
	"github.com/CinarAksoy/Compute-Fabric/internal/execution"
	"github.com/CinarAksoy/Compute-Fabric/internal/localcontrol"
	"golang.org/x/sys/windows"
)

var (
	user32   = windows.NewLazySystemDLL("user32.dll")
	shell32  = windows.NewLazySystemDLL("shell32.dll")
	gdi32    = windows.NewLazySystemDLL("gdi32.dll")
	kernel32 = windows.NewLazySystemDLL("kernel32.dll")

	procRegisterClassExW      = user32.NewProc("RegisterClassExW")
	procCreateWindowExW       = user32.NewProc("CreateWindowExW")
	procDefWindowProcW        = user32.NewProc("DefWindowProcW")
	procDestroyWindow         = user32.NewProc("DestroyWindow")
	procGetMessageW           = user32.NewProc("GetMessageW")
	procTranslateMessage      = user32.NewProc("TranslateMessage")
	procDispatchMessageW      = user32.NewProc("DispatchMessageW")
	procPostMessageW          = user32.NewProc("PostMessageW")
	procPostQuitMessage       = user32.NewProc("PostQuitMessage")
	procCreatePopupMenu       = user32.NewProc("CreatePopupMenu")
	procAppendMenuW           = user32.NewProc("AppendMenuW")
	procTrackPopupMenuEx      = user32.NewProc("TrackPopupMenuEx")
	procDestroyMenu           = user32.NewProc("DestroyMenu")
	procGetCursorPos          = user32.NewProc("GetCursorPos")
	procSetForegroundWindow   = user32.NewProc("SetForegroundWindow")
	procCreateIconIndirect    = user32.NewProc("CreateIconIndirect")
	procDestroyIcon           = user32.NewProc("DestroyIcon")
	procRegisterWindowMessage = user32.NewProc("RegisterWindowMessageW")

	procShellNotifyIconW = shell32.NewProc("Shell_NotifyIconW")

	procCreateDIBSection = gdi32.NewProc("CreateDIBSection")
	procCreateBitmap     = gdi32.NewProc("CreateBitmap")
	procDeleteObject     = gdi32.NewProc("DeleteObject")

	procGetModuleHandleW = kernel32.NewProc("GetModuleHandleW")
)

const (
	wmNull        = 0x0000
	wmDestroy     = 0x0002
	wmCommand     = 0x0111
	wmRButtonUp   = 0x0205
	wmLButtonDbl  = 0x0203
	wmApp         = 0x8000
	wmTrayIcon    = wmApp + 1
	wmUpdateState = wmApp + 2
	wmBalloon     = wmApp + 3
	wmExitTray    = wmApp + 4

	nimAdd    = 0x00000000
	nimModify = 0x00000001
	nimDelete = 0x00000002

	nifMessage = 0x00000001
	nifIcon    = 0x00000002
	nifTip     = 0x00000004
	nifInfo    = 0x00000010

	niifInfo  = 0x00000001
	niifError = 0x00000003

	mfString    = 0x00000000
	mfGrayed    = 0x00000001
	mfChecked   = 0x00000008
	mfPopup     = 0x00000010
	mfSeparator = 0x00000800

	tpmRightButton = 0x0002
	tpmBottomAlign = 0x0020
	tpmReturnCmd   = 0x0100
	tpmNonotify    = 0x0080

	dibRGBColors = 0
	biRGB        = 0
	trayIconID   = 1
)

type point struct {
	X, Y int32
}

type msg struct {
	HWnd     windows.Handle
	Message  uint32
	WParam   uintptr
	LParam   uintptr
	Time     uint32
	Pt       point
	LPrivate uint32
}

type wndClassExW struct {
	CbSize        uint32
	Style         uint32
	LpfnWndProc   uintptr
	CbClsExtra    int32
	CbWndExtra    int32
	HInstance     windows.Handle
	HIcon         windows.Handle
	HCursor       windows.Handle
	HbrBackground windows.Handle
	LpszMenuName  *uint16
	LpszClassName *uint16
	HIconSm       windows.Handle
}

type notifyIconDataW struct {
	CbSize           uint32
	HWnd             windows.Handle
	UID              uint32
	UFlags           uint32
	UCallbackMessage uint32
	HIcon            windows.Handle
	SzTip            [128]uint16
	DwState          uint32
	DwStateMask      uint32
	SzInfo           [256]uint16
	UVersion         uint32
	SzInfoTitle      [64]uint16
	DwInfoFlags      uint32
	GuidItem         windows.GUID
	HBalloonIcon     windows.Handle
}

type bitmapInfoHeader struct {
	BiSize          uint32
	BiWidth         int32
	BiHeight        int32
	BiPlanes        uint16
	BiBitCount      uint16
	BiCompression   uint32
	BiSizeImage     uint32
	BiXPelsPerMeter int32
	BiYPelsPerMeter int32
	BiClrUsed       uint32
	BiClrImportant  uint32
}

type bitmapInfo struct {
	BmiHeader bitmapInfoHeader
	BmiColors [1]uint32
}

type iconInfo struct {
	FIcon    int32
	XHotspot uint32
	YHotspot uint32
	HbmMask  windows.Handle
	HbmColor windows.Handle
}

func copyUTF16(dst []uint16, s string) {
	for i := range dst {
		dst[i] = 0
	}
	u, err := windows.UTF16FromString(s)
	if err != nil {
		return
	}
	if len(u) > len(dst) {
		u = u[:len(dst)]
		u[len(u)-1] = 0
	}
	copy(dst, u)
}

func acquireSingleInstance(stateDir string) (release func(), alreadyRunning bool, err error) {
	nameStr := "Local\\ComputeFabricTray-" + localcontrol.StateDirHash(stateDir)
	name, err := windows.UTF16PtrFromString(nameStr)
	if err != nil {
		return nil, false, err
	}
	h, cerr := windows.CreateMutex(nil, false, name)
	if cerr != nil {
		if h != 0 {
			_ = windows.CloseHandle(h)
		}
		if errors.Is(cerr, windows.ERROR_ALREADY_EXISTS) {
			return func() {}, true, nil
		}
		return nil, false, cerr
	}
	return func() {
		_ = windows.CloseHandle(h)
	}, false, nil
}

type balloonMsg struct {
	title   string
	text    string
	isError bool
}

type trayApp struct {
	cfg            config
	hwnd           windows.Handle
	taskbarCreated uint32
	icons          map[tray.IconKind]windows.Handle
	vm             atomic.Pointer[tray.ViewModel]
	balloonMu      sync.Mutex
	balloons       []balloonMsg
	ctx            context.Context
	cancel         context.CancelFunc
	menuOpen       atomic.Bool
}

var activeApp *trayApp

func createStatusIcon(kind tray.IconKind) (windows.Handle, error) {
	const size = 32
	bgra, mask := tray.RenderIconBGRA(kind, size)

	var bi bitmapInfo
	bi.BmiHeader = bitmapInfoHeader{
		BiSize:        uint32(unsafe.Sizeof(bitmapInfoHeader{})),
		BiWidth:       size,
		BiHeight:      -size, // top-down DIB
		BiPlanes:      1,
		BiBitCount:    32,
		BiCompression: biRGB,
	}
	var bits unsafe.Pointer
	hColor, _, err := procCreateDIBSection.Call(0, uintptr(unsafe.Pointer(&bi)), dibRGBColors, uintptr(unsafe.Pointer(&bits)), 0, 0)
	if hColor == 0 {
		return 0, err
	}
	defer procDeleteObject.Call(hColor)
	dst := unsafe.Slice((*byte)(bits), len(bgra))
	copy(dst, bgra)

	hMask, _, merr := procCreateBitmap.Call(size, size, 1, 1, uintptr(unsafe.Pointer(&mask[0])))
	if hMask == 0 {
		return 0, merr
	}
	defer procDeleteObject.Call(hMask)

	ii := iconInfo{
		FIcon:    1,
		HbmMask:  windows.Handle(hMask),
		HbmColor: windows.Handle(hColor),
	}
	hIcon, _, ierr := procCreateIconIndirect.Call(uintptr(unsafe.Pointer(&ii)))
	if hIcon == 0 {
		return 0, ierr
	}
	return windows.Handle(hIcon), nil
}

func (a *trayApp) currentVM() tray.ViewModel {
	if p := a.vm.Load(); p != nil {
		return *p
	}
	return tray.Present(localcontrol.StatusView{
		StatusSnapshot: localcontrol.StatusSnapshot{
			Connectivity:   localcontrol.ConnDisconnected,
			AdmissionState: localcontrol.StateOffline,
		},
	}, localcontrol.LocalPolicy{}, false, nil, a.cfg.dashboardURL)
}

func (a *trayApp) refreshState() {
	view, _ := localcontrol.ReadStatus(a.cfg.stateDir, time.Now().UTC())
	pol, hasPol, polErr := localcontrol.ReadPolicy(a.cfg.stateDir)
	vm := tray.Present(view, pol, hasPol, polErr, a.cfg.dashboardURL)
	a.vm.Store(&vm)
	if a.hwnd != 0 {
		procPostMessageW.Call(uintptr(a.hwnd), wmUpdateState, 0, 0)
	}
}

func (a *trayApp) queueBalloon(title, text string, isError bool) {
	if text == "" {
		return
	}
	a.balloonMu.Lock()
	a.balloons = append(a.balloons, balloonMsg{title: title, text: text, isError: isError})
	a.balloonMu.Unlock()
	if a.hwnd != 0 {
		procPostMessageW.Call(uintptr(a.hwnd), wmBalloon, 0, 0)
	}
}

func (a *trayApp) applyNotifyIcon(action uint32, balloon *balloonMsg) {
	vm := a.currentVM()
	var nid notifyIconDataW
	nid.CbSize = uint32(unsafe.Sizeof(nid))
	nid.HWnd = a.hwnd
	nid.UID = trayIconID
	nid.UFlags = nifMessage | nifIcon | nifTip
	nid.UCallbackMessage = wmTrayIcon
	nid.HIcon = a.icons[vm.Icon]
	copyUTF16(nid.SzTip[:], vm.Tooltip)
	if balloon != nil {
		nid.UFlags |= nifInfo
		copyUTF16(nid.SzInfoTitle[:], balloon.title)
		copyUTF16(nid.SzInfo[:], balloon.text)
		nid.DwInfoFlags = niifInfo
		if balloon.isError {
			nid.DwInfoFlags = niifError
		}
	}
	procShellNotifyIconW.Call(uintptr(action), uintptr(unsafe.Pointer(&nid)))
}

func (a *trayApp) removeNotifyIcon() {
	var nid notifyIconDataW
	nid.CbSize = uint32(unsafe.Sizeof(nid))
	nid.HWnd = a.hwnd
	nid.UID = trayIconID
	procShellNotifyIconW.Call(nimDelete, uintptr(unsafe.Pointer(&nid)))
}

func buildMenu(items []tray.MenuItem) windows.Handle {
	hMenu, _, _ := procCreatePopupMenu.Call()
	if hMenu == 0 {
		return 0
	}
	for _, item := range items {
		if item.Separator {
			procAppendMenuW.Call(hMenu, mfSeparator, 0, 0)
			continue
		}
		flags := uintptr(mfString)
		if !item.Enabled {
			flags |= mfGrayed
		}
		if item.Checked {
			flags |= mfChecked
		}
		label, _ := windows.UTF16PtrFromString(item.Label)
		if len(item.Children) > 0 {
			sub := buildMenu(item.Children)
			if sub != 0 {
				flags |= mfPopup
				procAppendMenuW.Call(hMenu, flags, uintptr(sub), uintptr(unsafe.Pointer(label)))
			}
			continue
		}
		procAppendMenuW.Call(hMenu, flags, uintptr(item.ID), uintptr(unsafe.Pointer(label)))
	}
	return windows.Handle(hMenu)
}

func (a *trayApp) showContextMenu() {
	if !a.menuOpen.CompareAndSwap(false, true) {
		return
	}
	defer a.menuOpen.Store(false)

	vm := a.currentVM()
	hMenu := buildMenu(vm.Menu)
	if hMenu == 0 {
		return
	}
	defer procDestroyMenu.Call(uintptr(hMenu))

	var pt point
	procGetCursorPos.Call(uintptr(unsafe.Pointer(&pt)))
	procSetForegroundWindow.Call(uintptr(a.hwnd))
	cmd, _, _ := procTrackPopupMenuEx.Call(
		uintptr(hMenu),
		tpmRightButton|tpmBottomAlign|tpmReturnCmd|tpmNonotify,
		uintptr(pt.X),
		uintptr(pt.Y),
		uintptr(a.hwnd),
		0,
	)
	procPostMessageW.Call(uintptr(a.hwnd), wmNull, 0, 0)
	if cmd != 0 {
		a.dispatchAsync(uint32(cmd))
	}
}

func (a *trayApp) dispatchAsync(actionID uint32) {
	go func() {
		opts := tray.ActionOptions{
			DashboardURL: a.cfg.dashboardURL,
			WaitStopped:  3 * time.Second,
			Sweep: func(ctx context.Context) ([]string, error) {
				sctx, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				rt := &execution.DockerServiceRuntime{
					State:        a.cfg.stateDir,
					DockerBinary: a.cfg.dockerBin,
				}
				items, serr := execution.SweepOwnedServices(sctx, rt)
				ids := make([]string, 0, len(items))
				for _, it := range items {
					ids = append(ids, it.ID)
				}
				return ids, serr
			},
		}
		res := tray.Dispatch(a.ctx, actionID, a.cfg.stateDir, opts)
		if res.OpenURL != "" {
			if safe, err := tray.ValidateDashboardURL(res.OpenURL); err == nil {
				_ = exec.Command("rundll32", "url.dll,FileProtocolHandler", safe).Start()
			}
		}
		if res.EditFile != "" {
			_ = exec.Command("notepad.exe", res.EditFile).Start()
		}
		a.refreshState()
		if res.BalloonText != "" {
			a.queueBalloon(res.BalloonTitle, res.BalloonText, res.IsError)
		}
		if res.Quit {
			procPostMessageW.Call(uintptr(a.hwnd), wmExitTray, 0, 0)
		}
	}()
}

func wndProc(hwnd windows.Handle, uMsg uint32, wParam, lParam uintptr) uintptr {
	a := activeApp
	if a != nil && a.taskbarCreated != 0 && uMsg == a.taskbarCreated {
		a.applyNotifyIcon(nimAdd, nil)
		return 0
	}
	switch uMsg {
	case wmTrayIcon:
		switch uint32(lParam & 0xFFFF) {
		case wmRButtonUp:
			a.showContextMenu()
		case wmLButtonDbl:
			a.dispatchAsync(tray.IDOpenDashboard)
		}
		return 0
	case wmCommand:
		if a != nil {
			a.dispatchAsync(uint32(wParam & 0xFFFF))
		}
		return 0
	case wmUpdateState:
		if a != nil {
			a.applyNotifyIcon(nimModify, nil)
		}
		return 0
	case wmBalloon:
		if a != nil {
			a.balloonMu.Lock()
			msgs := append([]balloonMsg(nil), a.balloons...)
			a.balloons = nil
			a.balloonMu.Unlock()
			for i := range msgs {
				a.applyNotifyIcon(nimModify, &msgs[i])
			}
		}
		return 0
	case wmExitTray:
		if a != nil {
			a.removeNotifyIcon()
		}
		procDestroyWindow.Call(uintptr(hwnd))
		return 0
	case wmDestroy:
		if a != nil {
			a.removeNotifyIcon()
		}
		procPostQuitMessage.Call(0)
		return 0
	}
	ret, _, _ := procDefWindowProcW.Call(uintptr(hwnd), uintptr(uMsg), wParam, lParam)
	return ret
}

func runTray(cfg config) error {
	release, alreadyRunning, err := acquireSingleInstance(cfg.stateDir)
	if err != nil {
		return err
	}
	if alreadyRunning {
		return nil
	}
	defer release()

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	icons := make(map[tray.IconKind]windows.Handle, 5)
	for _, kind := range []tray.IconKind{tray.IconGreen, tray.IconBlue, tray.IconAmber, tray.IconRed, tray.IconGray} {
		h, herr := createStatusIcon(kind)
		if herr != nil {
			for _, existing := range icons {
				procDestroyIcon.Call(uintptr(existing))
			}
			return herr
		}
		icons[kind] = h
	}
	defer func() {
		for _, h := range icons {
			procDestroyIcon.Call(uintptr(h))
		}
	}()

	taskbarName, _ := windows.UTF16PtrFromString("TaskbarCreated")
	tbMsg, _, _ := procRegisterWindowMessage.Call(uintptr(unsafe.Pointer(taskbarName)))

	app := &trayApp{
		cfg:            cfg,
		icons:          icons,
		taskbarCreated: uint32(tbMsg),
		ctx:            ctx,
		cancel:         cancel,
	}
	activeApp = app
	defer func() { activeApp = nil }()

	hInst, _, _ := procGetModuleHandleW.Call(0)
	className, _ := windows.UTF16PtrFromString("ComputeFabricTrayWindow")
	wc := wndClassExW{
		CbSize:        uint32(unsafe.Sizeof(wndClassExW{})),
		LpfnWndProc:   syscall.NewCallback(wndProc),
		HInstance:     windows.Handle(hInst),
		LpszClassName: className,
	}
	if atom, _, rerr := procRegisterClassExW.Call(uintptr(unsafe.Pointer(&wc))); atom == 0 {
		return rerr
	}
	title, _ := windows.UTF16PtrFromString("Compute Fabric Tray")
	hwnd, _, cerr := procCreateWindowExW.Call(
		0,
		uintptr(unsafe.Pointer(className)),
		uintptr(unsafe.Pointer(title)),
		0,
		0, 0, 0, 0,
		0, 0,
		hInst, 0,
	)
	if hwnd == 0 {
		return cerr
	}
	app.hwnd = windows.Handle(hwnd)

	app.refreshState()
	app.applyNotifyIcon(nimAdd, nil)

	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		ticker := time.NewTicker(cfg.pollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				app.refreshState()
			}
		}
	}()

	var m msg
	for {
		ret, _, _ := procGetMessageW.Call(uintptr(unsafe.Pointer(&m)), 0, 0, 0)
		if int32(ret) <= 0 {
			break
		}
		procTranslateMessage.Call(uintptr(unsafe.Pointer(&m)))
		procDispatchMessageW.Call(uintptr(unsafe.Pointer(&m)))
	}
	cancel()
	<-pollDone
	return nil
}
