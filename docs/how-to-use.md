# How to Use

The production build of Warp does not allow overriding the session sharing server URL, so it cannot connect to a custom server.

To try this server out, you'll need to run a custom build of the Warp terminal:

1. Check out the custom branch: https://github.com/oesni/warp/tree/oesni/oss-server
2. Build it as the `oss` channel. Running `./script/run` builds with the `oss` channel by default — see the **Building the Repo Locally** section of the repo's README.
3. Launch the custom build and configure the session sharing server URL under the **OSS** tab in settings.

![oss-config](oss-config.png)
