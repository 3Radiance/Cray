{
  # Unified multi-target dev environment for cray, assembled from:
  #   - flake.nix        (main FHS dev shell: rust-analyzer, gh, go, perf)
  #   - flake.linux      (musl target + musl64 cross cc in the FHS shell)
  #   - ~/doh/flake.android.nix (Android NDK shell)
  # Windows is intentionally absent for now: the core is linux-tied in
  # several places.
  #
  # Usage (this file is reached through the multi/flake.nix symlink,
  # because a flake must live in a directory as flake.nix):
  #   nix develop ./multi            # linux FHS shell (default)
  #   nix develop ./multi#android    # android shell
  #
  # Static musl build (inside the linux shell, env already exported):
  #   cargo build --release --target x86_64-unknown-linux-musl
  # Android build (inside the android shell):
  #   cargo build --target aarch64-linux-android
  description = "Cray multi-target dev env: linux (musl) + android";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
    rust-overlay.url = "github:oxalica/rust-overlay";
  };

  outputs = { self, nixpkgs, flake-utils, rust-overlay, ... }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        overlays = [ (import rust-overlay) ];
        pkgs = import nixpkgs {
          inherit system overlays;
          config.allowUnfree = true;
        };

        # One toolchain carrying both cross targets used below.
        rustToolchain = pkgs.rust-bin.stable.latest.default.override {
          extensions = [ "rust-src" "rust-analyzer" ];
          targets = [
            "x86_64-unknown-linux-musl"
            "aarch64-linux-android"
          ];
        };

        proxyUrl = "http://127.0.0.1:10811";

        # --- Linux FHS shell (flake.nix + flake.linux merged) ---
        linuxFhs = pkgs.buildFHSEnv {
          name = "cray-fhs";

          targetPkgs = pkgs: with pkgs; [
            # Rust & Cargo из оверлея (musl + android targets included)
            rustToolchain
            rust-analyzer

            # C/C++ & LLVM / Clang
            gcc
            clang
            llvmPackages.libclang

            linuxPackages.perf

            # Build tools
            cmake
            gnumake
            pkg-config
            ninja
            go

            # System libs
            glibc
            glibc.dev
            openssl
            openssl.dev
            libunwind
            zlib

            gh

            # musl cross toolchain (static linux builds)
            pkgsCross.musl64.stdenv.cc
          ];

          profile = ''
            export HTTP_PROXY="${proxyUrl}"
            export HTTPS_PROXY="${proxyUrl}"
            export http_proxy="${proxyUrl}"
            export https_proxy="${proxyUrl}"
            export ALL_PROXY="${proxyUrl}"
            export all_proxy="${proxyUrl}"

            export LIBCLANG_PATH="${pkgs.llvmPackages.libclang.lib}/lib"
            export BINDGEN_EXTRA_CLANG_ARGS="-I${pkgs.glibc.dev}/include"

            export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER="gcc"

            # musl cross compiler for btls-sys (cmake) and the rust linker
            export CC_x86_64_unknown_linux_musl="x86_64-unknown-linux-musl-gcc"
            export CXX_x86_64_unknown_linux_musl="x86_64-unknown-linux-musl-g++"
            export AR_x86_64_unknown_linux_musl="x86_64-unknown-linux-musl-ar"
            export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER="x86_64-unknown-linux-musl-gcc"
          '';

          runScript = "zsh";
        };

        # --- Android shell (from ~/doh/flake.android.nix, proxy -> 10811) ---
        androidComposition = pkgs.androidenv.composeAndroidPackages {
          includeNDK = true;
          ndkVersion = "26.1.10909125";
        };
        ndk = androidComposition.ndk-bundle;

        androidShell = pkgs.mkShell {
          buildInputs = with pkgs; [
            rustToolchain
            pkg-config
            cmake
            ninja
            go

            llvmPackages.clang
            llvmPackages.bintools
          ];

          shellHook = ''
            export LIBCLANG_PATH="${pkgs.llvmPackages.libclang.lib}/lib"
            export ALL_PROXY="socks5://127.0.0.1:10811"

            export ANDROID_NDK_HOME="${ndk}/libexec/android-sdk/ndk-bundle"
            if [ ! -d "$ANDROID_NDK_HOME" ]; then
              export ANDROID_NDK_HOME="${ndk}/libexec/android-sdk/ndk/26.1.10909125"
            fi
            if [ ! -d "$ANDROID_NDK_HOME" ]; then
              export ANDROID_NDK_HOME="${ndk}"
            fi

            NDK_BIN="$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/linux-x86_64/bin"
            NDK_SYSROOT="$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/linux-x86_64/sysroot"

            TOOLCHAIN_WRAPPER="/tmp/android_aarch64_toolchain.cmake"
            cat <<EOF > "$TOOLCHAIN_WRAPPER"
            set(ANDROID_ABI "arm64-v8a" CACHE STRING "" FORCE)
            set(ANDROID_PLATFORM "android-29" CACHE STRING "" FORCE)
            set(ANDROID_STL "c++_static" CACHE STRING "" FORCE)
            include("$ANDROID_NDK_HOME/build/cmake/android.toolchain.cmake")
            EOF

            export CMAKE_TOOLCHAIN_FILE="$TOOLCHAIN_WRAPPER"
            export CMAKE_TOOLCHAIN_FILE_aarch64_linux_android="$TOOLCHAIN_WRAPPER"

            unset CPATH
            unset C_INCLUDE_PATH
            unset CPLUS_INCLUDE_PATH
            unset NIX_CFLAGS_COMPILE
            unset NIX_LDFLAGS

            BINDGEN_FLAGS="--target=aarch64-linux-android --sysroot=$NDK_SYSROOT -isystem $NDK_SYSROOT/usr/include -isystem $NDK_SYSROOT/usr/include/aarch64-linux-android"
            export BINDGEN_EXTRA_CLANG_ARGS="$BINDGEN_FLAGS"
            export BINDGEN_EXTRA_CLANG_ARGS_aarch64_linux_android="$BINDGEN_FLAGS"

            export CC_aarch64_linux_android="$NDK_BIN/aarch64-linux-android29-clang"
            export CXX_aarch64_linux_android="$NDK_BIN/aarch64-linux-android29-clang++"
            export AR_aarch64_linux_android="$NDK_BIN/llvm-ar"

            export CFLAGS_aarch64_linux_android="--target=aarch64-linux-android29"
            export CXXFLAGS_aarch64_linux_android="--target=aarch64-linux-android29"

            export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$NDK_BIN/aarch64-linux-android29-clang"
            export CARGO_TARGET_AARCH64_LINUX_ANDROID_RUSTFLAGS="-C link-arg=-fuse-ld=lld -C link-arg=-static-libstdc++"
          '';
        };
      in
      {
        devShells.default = linuxFhs.env;
        devShells.android = androidShell;
      }
    );
}
